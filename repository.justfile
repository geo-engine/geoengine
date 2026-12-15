# This justfile contains repository-wide tasks.

mod api-clients
mod backend 'geoengine'
mod common 'common.justfile'
mod python
mod ui
mod www

_default:
    @just --list

# Format all repository-wide files. This includes justfiles and README files. Format them with `--write`.
[arg("write", long="write", value="true", help="Whether to write the formatted files back to disk.")]
[group("lint")]
format write="false": (format-justfiles write) (format-md write) (format-json write)

# Check if justfiles are formatted correctly. Format them with `--write`.
[arg("write", long="write", value="true", help="Whether to write the formatted files back to disk.")]
[group("lint")]
format-justfiles write="false": common::_clear
    just --fmt {{ if write != "true" { "--check" } else { "" } }} --unstable --justfile api-clients/justfile
    just --fmt {{ if write != "true" { "--check" } else { "" } }} --unstable --justfile ci.justfile
    just --fmt {{ if write != "true" { "--check" } else { "" } }} --unstable --justfile common.justfile
    just --fmt {{ if write != "true" { "--check" } else { "" } }} --unstable --justfile geoengine/justfile
    just --fmt {{ if write != "true" { "--check" } else { "" } }} --unstable --justfile justfile
    just --fmt {{ if write != "true" { "--check" } else { "" } }} --unstable --justfile python/justfile
    just --fmt {{ if write != "true" { "--check" } else { "" } }} --unstable --justfile repository.justfile
    just --fmt {{ if write != "true" { "--check" } else { "" } }} --unstable --justfile ui/justfile
    just --fmt {{ if write != "true" { "--check" } else { "" } }} --unstable --justfile www/justfile

# Lists the tracked and untracked files that prettier checks, without the git-ignored ones
# (build output, virtual envs, caches, …). Takes the file pattern as the last argument.
FORMAT_FILES := '\
    git ls-files -z --cached --others --exclude-standard -- \
    ":!:api-clients/python/" \
    ":!:api-clients/rust/" \
    ":!:api-clients/typescript/" \
    ":!:geoengine/test_data/" \
    ":!:openapi.json" `# generated file` \
    ":!:www/" `# covered by www itself` \
    '

# `--no-error-on-unmatched-pattern` skips tracked files that were deleted locally.
PRETTIER := "xargs -0 -r npx prettier --no-error-on-unmatched-pattern"

# Check if markdown files are formatted correctly. Format them with `--write`.
[arg("write", long="write", value="true", help="Whether to write the formatted files back to disk.")]
[group("lint")]
[script("bash")]
format-md write="false": common::_clear
    set -euo pipefail
    {{ FORMAT_FILES }} "*.md" \
    | {{ PRETTIER }} {{ if write != "true" { "--check" } else { "--write" } }} --

# Check if JSON files are formatted correctly. Format them with `--write`.
[arg("write", long="write", value="true", help="Whether to write the formatted files back to disk.")]
[group("lint")]
[script("bash")]
format-json write="false": common::_clear
    set -euo pipefail
    {{ FORMAT_FILES }} "*.json" \
    | {{ PRETTIER }} {{ if write != "true" { "--check" } else { "--write" } }} --

VERSION_CMD := "cd geoengine && cargo metadata --manifest-path Cargo.toml --format-version=1 --no-deps | jq -r '.packages[0].version'"
PYTHON_VERSION_CMD := 'pipx run toml-cli get --toml-path "python/pyproject.toml" "project.version"'
PYTHON_DEP_VERSION_CMD := 'pipx run toml-cli get --toml-path "python/pyproject.toml" "project.dependencies[0]" | sed -E "s/.*==\s*//"'
API_CLIENT_VERSION_CMD := "python3 -c \"import configparser;cp=configparser.ConfigParser();cp.read('api-clients/.generation/config.ini');print(cp['general']['version'])\""

# Increases the version number for Geo Engine and then updates api-clients, Python, UI, etc. accordingly.
[arg("major", long="major", value="true", help="Whether to increase the minor version instead of the patch version.")]
increase-version-number major="false": common::_clear
    cargo set-version \
        --bump {{ if major == "true" { "minor" } else { "patch" } }} \
        --exclude geoengine-expression-deps \
        --manifest-path geoengine/Cargo.toml

    @echo "New version: `{{ VERSION_CMD }}`"

    GEOENGINE_JUST_NO_CLEAR=true \
        just repo _increase-version-number `{{ VERSION_CMD }}`

    git cliff --tag `{{ VERSION_CMD }}` --output CHANGELOG.md

_increase-version-number version: backend::generate-openapi-spec (api-clients::update-config version)
    # the Rust API client is a path dependency outside the workspace, so `cargo set-version` cannot update its version in the lock file
    cargo update --workspace --manifest-path geoengine/Cargo.toml
    pipx run toml-cli set --toml-path "python/pyproject.toml" "project.version" "{{ version }}"
    pipx run toml-cli set --toml-path "python/pyproject.toml" "project.dependencies[0]" "geoengine-api-client == {{ version }}"
    cd ui && npm version "{{ version }}" --no-git-tag-version --allow-same-version

# Print the current version number of Geo Engine. Usage: `just repo print-version-number`.
print-version-number:
    @echo `{{ VERSION_CMD }}`

print-version-tag:
    @echo v`{{ VERSION_CMD }}`

# Print the release notes of the current, not yet tagged version, i.e., its CHANGELOG.md section without the heading. Usage: `just repo print-release-notes`.
print-release-notes:
    @git cliff --unreleased --tag `{{ VERSION_CMD }}` --strip all | sed '1{/^## /d}'

# Print the commit message of a release, after the version was increased. `cliff.toml` skips this commit, so it never shows up in the changelog. Usage: `just repo print-release-commit-message 0.10.0 minor`.
[arg("bump", help="Version bump, `minor` or `major`.")]
[arg("old-version", help="Version before the release.")]
print-release-commit-message old-version bump:
    @echo "build: release `{{ VERSION_CMD }}`"
    @echo
    @echo "Increase the version from {{ old-version }} to `{{ VERSION_CMD }}` ({{ bump }}) and update the"
    @echo "OpenAPI spec, API clients, Python library, UI and CHANGELOG.md accordingly."

# Print the body of the release PR, after the version was increased. Usage: `just repo print-release-pr-body 0.10.0 minor`.
[arg("bump", help="Version bump, `minor` or `major`.")]
[arg("run-url", help="URL of the workflow run that created the PR.")]
[arg("old-version", help="Version before the release.")]
[script("bash")]
print-release-pr-body old-version bump run-url="":
    set -euo pipefail

    NEW_VERSION="$({{ VERSION_CMD }})"

    echo "Release **$NEW_VERSION** (previous version: {{ old-version }}, bump: \`{{ bump }}\`)."
    echo
    if [ -n "{{ run-url }}" ]; then
      echo "This PR was created by the [Release PR workflow]({{ run-url }})."
    fi
    echo "It updates the version in Cargo, the OpenAPI spec, the API clients, the Python library and the UI, and regenerates \`CHANGELOG.md\`."
    echo
    echo "## Checklist"
    echo
    echo "- [ ] The changelog below is complete and correct (edit \`CHANGELOG.md\` on this branch if needed)"
    echo "- [ ] CI is green"
    echo
    echo "Merging this PR triggers the publish workflow: it publishes the packages and creates the tag \`v$NEW_VERSION\` and the GitHub release."
    echo
    echo "## Changelog"
    echo
    just repo print-release-notes

# Print the current version number of the API client. Usage: `just repo print-api-client-version`.
print-published-api-client-rust-version:
    @cargo info geoengine-api-client | sed -n 's/^version: //p'

# Print the current version number of the API client. Usage: `just repo print-api-client-version`.
print-published-api-client-typescript-version:
    @npm view @geoengine/api-client version

# Print the current version number of the API client. Usage: `just repo print-api-client-version`.
print-published-api-client-python-version:
    @curl -s "https://pypi.org/pypi/geoengine-api-client/json" | jq -r '.info.version'

# Print the current version number of the Python library. Usage: `just repo print-python-library-version`.
print-published-python-version:
    @curl -s "https://pypi.org/pypi/geoengine/json" | jq -r '.info.version'

# Check if the current version of Geo Engine API Client is already published on crates.io. Usage: `just repo is-api-client-rust-already-published`.
is-api-client-rust-already-published: (_is-already-published "print-published-api-client-rust-version")

# Check if the current version of Geo Engine API Client is already published on npm. Usage: `just repo is-api-client-typescript-already-published`.
is-api-client-typescript-already-published: (_is-already-published "print-published-api-client-typescript-version")

# Check if the current version of Geo Engine API Client is already published on PyPI. Usage: `just repo is-api-client-python-already-published`.
is-api-client-python-already-published: (_is-already-published "print-published-api-client-python-version")

# Check if the current version of the Python library is already published on PyPI. Usage: `just repo is-python-library-already-published`.
is-python-library-already-published: (_is-already-published "print-published-python-version")

_is-already-published other-version-cmd:
    @{{ if shell("just repo print-version-number") == shell("just repo $1", other-version-cmd) { 'echo "true"' } else { 'echo "false"' } }}

# Check if the current version of the Geo Engine container is already published on quay.io. Usage: `just repo is-container-already-published geoengine v0.9.1`.
is-container-already-published repository tag organization="geoengine":
    @podman run docker://quay.io/skopeo/stable:latest inspect docker://quay.io/{{ organization }}/{{ repository }}:{{ tag }} > /dev/null 2>&1 && echo "true" || echo "false"

# Check if the current version of Geo Engine is already published as git tag. Usage: `just repo is-tag-already-published`.
is-tag-already-published:
    @git show-ref --tags "{{ `just repo print-version-tag` }}" --quiet && echo "true" || echo "false"

# Check repository-wide lints. Usage: `just repo lint`. Automatically fix issues where possible with `--fix`.
[arg("fix", long="fix", value="true", help="Automatically apply fixes where possible.")]
lint fix="false": (format fix) lint-version-numbers lint-markdown lint-generated-code

# Check that version numbers are consistent across the project. Usage: `just repo lint-version-numbers`.
[group("lint")]
lint-version-numbers: common::_clear
    @echo "Checking if version numbers are consistent across the project ({{ shell(VERSION_CMD) }})…"
    @{{ if shell(VERSION_CMD) == shell(PYTHON_VERSION_CMD) { 'echo "Python library version is consistent."' } else { error("Python library has wrong version (" + shell(PYTHON_VERSION_CMD) + ").") } }}
    @{{ if shell(VERSION_CMD) == shell(PYTHON_DEP_VERSION_CMD) { 'echo "Python library dependency is consistent."' } else { error("Python library dependency has wrong version (" + shell(PYTHON_DEP_VERSION_CMD) + ").") } }}
    @{{ if shell(VERSION_CMD) == shell(API_CLIENT_VERSION_CMD) { 'echo "API client version is consistent."' } else { error("API client has wrong version (" + shell(API_CLIENT_VERSION_CMD) + ").") } }}

# Check that generated code is up to date and that there are no uncommitted changes in the git repository. Usage: `just repo lint-generated-code`.
[group('lint')]
lint-generated-code: common::_clear backend::generate-openapi-spec api-clients::build www::build && common::check-no-changes-in-git-repo

# Check that all Markdown links are valid. Usage: `just repo lint-markdown`.
lint-markdown: common::_clear
    npx markdown-link-check \
    -c .markdown-link-check.json \
    README.md AGENTS.md \
    api-clients/README.md api-clients/AGENTS.md \
    geoengine/README.md geoengine/AGENTS.md \
    python/README.md python/AGENTS.md \
    ui/README.md ui/AGENTS.md \
    www/README.md www/AGENTS.md

# Mark the generated files of a pull request as viewed for yourself, so that "Hide viewed files" hides them. Usage: `just repo mark-generated-files-viewed 1234`.
# Generated files are the ones marked `linguist-generated` in `.gitattributes`. GitHub resets the mark when a file changes again.
[arg("pr", help="Number of the pull request.")]
[group("review")]
[script("bash")]
mark-generated-files-viewed pr: common::_clear
    set -euo pipefail
    batch_size=50

    pr_id=$(gh pr view "{{ pr }}" --json id --jq .id)
    # assign before splitting into arrays: `set -e` ignores failures inside `< <(...)`
    changed_files=$(gh api --paginate "repos/{owner}/{repo}/pulls/{{ pr }}/files" --jq '.[].filename')
    generated_files=$(
        printf '%s\n' "$changed_files" \
        | git check-attr --stdin linguist-generated \
        | awk -F': ' '$3 == "true" { print $1 }'
    )
    mapfile -t changed < <(printf '%s' "$changed_files")
    mapfile -t generated < <(printf '%s' "$generated_files")

    # one GraphQL request per batch, with one aliased mutation per file
    for ((i = 0; i < ${#generated[@]}; i += batch_size)); do
        query=$(
            printf '%s\n' "${generated[@]:i:batch_size}" \
            | jq -Rrs --arg id "$pr_id" '
                split("\n") | map(select(. != "")) | to_entries
                | map("m\(.key): markFileAsViewed(input: {pullRequestId: \($id | tojson), path: \(.value | tojson)}) { clientMutationId }")
                | "mutation { \(join(" ")) }"
            '
        )
        gh api graphql -f query="$query" > /dev/null
    done

    echo "Marked ${#generated[@]} of ${#changed[@]} changed files as viewed in #{{ pr }}."
