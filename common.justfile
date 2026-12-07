_default:
    @just --list

# Clear the terminal once per `just` invocation, even if recipes of several modules depend on it. Never fails, e.g. in a CI.
# Set `GEOENGINE_JUST_NO_CLEAR` to any value to never clear, e.g. when a recipe calls `just` itself.
[script("sh")]
_clear:
    [ -z "${GEOENGINE_JUST_NO_CLEAR:-}" ] || exit 0
    # empty if the process does not exist; it distinguishes a reused PID. `/proc` (Linux) is much faster than `ps` (macOS).
    start_time() {
      if [ -r /proc/self/stat ]; then
        cut -d ' ' -f 22 "/proc/$1/stat" 2>/dev/null
      else
        LC_ALL=C ps -o lstart= -p "$1" 2>/dev/null | tr -d ' :'
      fi
    }
    # removes the markers of `just` processes that have ended
    remove_stale_markers() {
      for stale in "$dir"/*-*; do
        name="${stale##*/}"
        [ ! -e "$stale" ] || [ "$(start_time "${name%%-*}")" = "${name#*-}" ] || rm -rf "$stale"
      done
    }
    # succeeds only for the first `_clear` of this `just` process, also among parallel recipes (e.g. `just run`):
    # `set -C` creates the marker atomically or fails, unlike `mkdir` of uutils, which may succeed if it loses the race
    claim_clear() { (set -C; : > "$marker") 2>/dev/null; }
    # waits until the first `_clear` has cleared, so it does not clear the output of this recipe; at most 1 s, in case it was killed
    wait_until_cleared() {
      i=0
      until [ -s "$marker" ] || [ $((i += 1)) -gt 100 ]; do sleep 0.01; done
    }
    mark_cleared() { echo cleared > "$marker"; }

    # every module has its own `_clear`, so they share a marker for the `just` process
    dir="${XDG_RUNTIME_DIR:-${TMPDIR:-/tmp}}/geoengine-just-clear-$(id -u 2>/dev/null)"
    marker="$dir/{{ just_pid() }}-$(start_time {{ just_pid() }})"
    # a directory planted by another user (e.g. in `/tmp`) is not used
    if mkdir -p -m 700 "$dir" 2>/dev/null && [ -O "$dir" ] && [ ! -L "$dir" ]; then
      remove_stale_markers
      if claim_clear; then
        clear 2>/dev/null
        mark_cleared
      else
        wait_until_cleared
      fi
    else
      clear 2>/dev/null
    fi
    exit 0

# Check if there are uncommitted changes in the git repository. If there are, print an error message and exit with a non-zero status code. Otherwise, print a success message.
[group('ci')]
check-no-changes-in-git-repo:
    #!/usr/bin/env bash
    set -euo pipefail
    # fail if `git status` itself fails (e.g. due to the ownership check), instead of treating its empty output as clean
    changes="$(git status --porcelain)"
    if [ -n "$changes" ]; then
      echo "Error: Uncommitted changes found in git repository."
      echo "$changes"
      exit 1
    else
      echo "No uncommitted changes found in git repository."
    fi

# Wait for a port to be open. If the port is not open, wait for a specified amount of time and check again. Repeat until the port is open.
[arg("port", help="Port to wait for.")]
[arg("sleep", long="sleep", help="Time in seconds to sleep between checks.")]
[group('ci')]
[script("python3")]
wait-for-port port sleep="1.0":
    import socket
    import time
    import sys

    port = int("{{ port }}")
    sleep_time = float("{{ sleep }}")

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
      s.settimeout(1)
      while True:
        try:
          s.connect(("localhost", port))
          print(f"Port {port} is open.")
          break
        except (socket.timeout, ConnectionRefusedError, ConnectionAbortedError):
          print(f"Port {port} is not open. Retrying in {sleep_time} seconds...")
          time.sleep(sleep_time)

# Run a command in the current directory and retry it after a linearly growing pause if it fails. Use it for downloads that have no retries of their own.
[arg("backoff", help="Pause in seconds after the first failed attempt, growing linearly with each further one.")]
[arg("command", help="Command and its arguments.")]
[arg("attempts", help="Maximum number of attempts.")]
[group('ci')]
[no-cd]
[positional-arguments]
retry attempts backoff +command:
    #!/usr/bin/env bash
    set -uo pipefail
    attempts="$1"
    backoff="$2"
    shift 2
    for attempt in $(seq 1 "$attempts"); do
      "$@" && exit 0
      if [ "$attempt" -lt "$attempts" ]; then
        pause=$((attempt * backoff))
        echo "Attempt $attempt/$attempts of \`$*\` failed. Retrying in ${pause}s..." >&2
        sleep "$pause"
      fi
    done
    echo "All $attempts attempts of \`$*\` failed." >&2
    exit 1
