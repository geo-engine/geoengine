#!/usr/bin/env bash
# Watch the CODE-DE S3 (eodata.code-de.org) rate-limit quota, side by side for
#   (a) the provider's own S3 keys (what anonymous EOdyssey visitors spend), and
#   (b) the signed-in user's own CloudFerro account (temporary S3 keys from TED).
#
# CODE-DE answers every signed S3 request with
#   x-ratelimit-limit: 5000, 5000;w=60     (5000 requests per 60 s window)
#   x-ratelimit-remaining: <n>             (requests left in the current window)
#   x-ratelimit-reset: <s>                 (seconds until the window resets)
# Unsigned requests get 403 and no such headers. There is no other quota (volume) header.
#
# Each probe is one signed HEAD request and itself costs 1 request of the quota.
#
# Secrets are never passed on command lines (curl reads them from stdin via -K -) and never printed.
#   - provider keys: AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY from the environment, or from
#     ENV_FILE (a .env file with these two variables, e.g. the one of the EDV bootstrapper)
#   - user token: read from the local backend's Postgres (oidc_session_tokens, stored unencrypted
#     unless the Settings.toml sets an [oidc] token_encryption_password); exchanged once
#     at TED for temporary S3 keys, which are cached in memory until shortly before they expire.
#
# Usage: docs/watch-code-de-s3-quota.sh [interval_seconds]
# Env overrides:
#   INTERVAL (default 5)           seconds between probes of each column
#   ENV_FILE                       .env file with the provider keys, if they are not in the environment
#   S3_URL                         object/bucket to HEAD (default https://eodata.code-de.org/eodata/)
#   PG_SCHEMA (default geoengine)  PGHOST/PGPORT/PGUSER/PGDATABASE/PGPASSWORD (default localhost/5432/geoengine x3)
#   SESSION_ID                     use this Geo Engine OIDC session instead of the most recent one
#   TED_URL                        default https://ted.cloudferro.com/api/v1/credentials
#   TED_DURATION (default 3600)    requested grant duration in seconds
#   TED_RETRY (default 60)         seconds before retrying a failed token lookup / TED exchange
#   SIDES (default "provider user") which columns to show
set -uo pipefail

INTERVAL="${1:-${INTERVAL:-5}}"
ENV_FILE="${ENV_FILE:-}"
S3_URL="${S3_URL:-https://eodata.code-de.org/eodata/}"
PG_SCHEMA="${PG_SCHEMA:-geoengine}"
TED_URL="${TED_URL:-https://ted.cloudferro.com/api/v1/credentials}"
TED_DURATION="${TED_DURATION:-3600}"
SIDES="${SIDES:-provider user}"
export PGHOST="${PGHOST:-localhost}" PGPORT="${PGPORT:-5432}" PGUSER="${PGUSER:-geoengine}" \
       PGDATABASE="${PGDATABASE:-geoengine}" PGPASSWORD="${PGPASSWORD:-geoengine}"

for tool in curl jq psql; do
    command -v "$tool" >/dev/null || { echo "missing tool: $tool" >&2; exit 1; }
done
[[ "$PG_SCHEMA" =~ ^[a-z_][a-z0-9_]*$ ]] || { echo "invalid PG_SCHEMA" >&2; exit 1; }

# --- provider keys (read, never echoed) ---
PROVIDER_KEY="${AWS_ACCESS_KEY_ID:-}" PROVIDER_SECRET="${AWS_SECRET_ACCESS_KEY:-}"
if [[ -n "$ENV_FILE" && -r "$ENV_FILE" ]]; then
    PROVIDER_KEY="$(grep -m1 '^AWS_ACCESS_KEY_ID=' "$ENV_FILE" | cut -d= -f2- | tr -d '"'"'"'\r')"
    PROVIDER_SECRET="$(grep -m1 '^AWS_SECRET_ACCESS_KEY=' "$ENV_FILE" | cut -d= -f2- | tr -d '"'"'"'\r')"
fi

# --- user grant from TED (cached) ---
USER_KEY="" USER_SECRET="" USER_TOKEN_S3="" USER_EXPIRES=0 USER_NOTE="not signed in" USER_RETRY_AT=0
TED_RETRY="${TED_RETRY:-60}"  # seconds to wait after a failed TED exchange

user_access_token() {
    local where="t.access_token_valid_until > now()"
    if [[ -n "${SESSION_ID:-}" ]]; then
        [[ "$SESSION_ID" =~ ^[0-9a-fA-F-]{36}$ ]] || { echo ""; return; }
        where="$where AND t.session_id = '$SESSION_ID'"
    fi
    psql -XAtq -c "SELECT convert_from(t.access_token, 'UTF8') FROM ${PG_SCHEMA}.oidc_session_tokens t
        WHERE t.access_token_encryption_nonce IS NULL AND $where
        ORDER BY t.access_token_valid_until DESC LIMIT 1" 2>/dev/null
}

refresh_user_grant() {
    local now token response code body
    now="$(date +%s)"
    (( USER_EXPIRES - now > 300 )) && return 0
    (( now < USER_RETRY_AT )) && { USER_KEY=""; return 1; }
    USER_RETRY_AT=$(( now + TED_RETRY ))
    token="$(user_access_token)"
    if [[ -z "$token" ]]; then
        USER_NOTE="no OIDC token: sign in, then pan the map"
        USER_KEY=""
        return 1
    fi
    # the token goes to TED only, via stdin
    response="$(printf 'header = "Authorization: Bearer %s"\n' "$token" | curl -sS -K - -m 20 \
        -X POST -H 'Content-Type: application/json' \
        -d "{\"duration_seconds\": ${TED_DURATION}}" -w '\n%{http_code}' "$TED_URL" 2>&1)"
    unset token
    code="${response##*$'\n'}"
    body="${response%$'\n'*}"
    if [[ "$code" != 2* ]]; then
        USER_NOTE="TED HTTP $code $(jq -r '[.code?, .message?, .detail?] | map(select(. != null)) | join(" ")' <<<"$body" 2>/dev/null | cut -c1-60)"
        USER_KEY=""
        return 1
    fi
    USER_KEY="$(jq -r .access_key_id <<<"$body")"
    USER_SECRET="$(jq -r .secret_access_key <<<"$body")"
    USER_TOKEN_S3="$(jq -r .session_token <<<"$body")"
    USER_EXPIRES="$(date -d "$(jq -r .expiration <<<"$body")" +%s 2>/dev/null || echo 0)"
    USER_NOTE="TED grant until $(date -d "@$USER_EXPIRES" +%H:%M:%S)"
}

# HEAD with SigV4; prints "status remaining limit reset"
probe() {
    local key="$1" secret="$2" session_token="${3:-}" headers status remaining limit reset
    headers="$(
        {
            printf 'user = "%s:%s"\n' "$key" "$secret"
            [[ -n "$session_token" ]] && printf 'header = "x-amz-security-token: %s"\n' "$session_token"
        } | curl -sS -K - -m 20 -I --aws-sigv4 'aws:amz:us-east-1:s3' "$S3_URL" 2>&1 | tr -d '\r'
    )"
    status="$(awk 'toupper($1) ~ /^HTTP/ {s=$2} END {print s ? s : "ERR"}' <<<"$headers")"
    remaining="$(awk -F': ' 'tolower($1)=="x-ratelimit-remaining" {print $2}' <<<"$headers" | head -1)"
    limit="$(awk -F': ' 'tolower($1)=="x-ratelimit-limit" {print $2}' <<<"$headers" | head -1)"
    reset="$(awk -F': ' 'tolower($1)=="x-ratelimit-reset" {print $2}' <<<"$headers" | head -1)"
    echo "${status} ${remaining:--} ${limit%%,*} ${reset:--}"
}

column() {
    local side="$1" result status remaining limit reset
    case "$side" in
        provider)
            [[ -z "$PROVIDER_KEY" ]] && { printf '%-44s' "no provider keys: set ENV_FILE"; return; }
            result="$(probe "$PROVIDER_KEY" "$PROVIDER_SECRET")" ;;
        user)
            refresh_user_grant
            [[ -z "$USER_KEY" ]] && { printf '%-44s' "${USER_NOTE:0:44}"; return; }
            result="$(probe "$USER_KEY" "$USER_SECRET" "$USER_TOKEN_S3")" ;;
    esac
    read -r status remaining limit reset <<<"$result"
    case "$status" in
        429|503) status="$status THROTTLED" ;;
    esac
    printf '%-44s' "HTTP ${status}  ${remaining}/${limit:--} left, reset ${reset}s"
}

echo "S3 quota watcher: HEAD $S3_URL every ${INTERVAL}s per column (each probe costs 1 request)."
printf '%-8s  ' "time"
for side in $SIDES; do
    case "$side" in
        provider) printf '%-44s' "(a) provider keys (anonymous)" ;;
        user) printf '%-44s' "(b) signed-in user (TED, schema $PG_SCHEMA)" ;;
    esac
done
echo
while true; do
    printf '%-8s  ' "$(date +%H:%M:%S)"
    for side in $SIDES; do column "$side"; done
    [[ " $SIDES " == *" user "* && -n "$USER_KEY" ]] && printf '  [%s]' "$USER_NOTE"
    echo
    sleep "$INTERVAL"
done
