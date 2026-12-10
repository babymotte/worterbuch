# shellcheck shell=bash
# Shared helpers for the *-prereleases.sh scripts, sourced, not executed.
#
# Requires an authenticated gh CLI. The repository defaults to
# babymotte/worterbuch, override with GH_REPO=owner/repo (needed because
# this checkout has more than one remote; in GitHub Actions the workflows set
# it to the current repository).

: "${GH_REPO:=babymotte/worterbuch}"
export GH_REPO

# error <message>: annotation in GitHub Actions, plain stderr line elsewhere
error() {
    if [[ "${GITHUB_ACTIONS:-}" == "true" ]]; then
        echo "::error::$1"
    else
        echo "error: $1" >&2
    fi
}

# require_version_tag <tag>: exits unless the tag looks like v1.6.0, so that
# an empty or partial tag cannot match a whole range of releases
require_version_tag() {
    if [[ ! "${1:-}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        error "tag must look like v1.6.0, got '${1:-}'"
        exit 2
    fi
}

# list_releases <jq condition>: "<release id> <tag name>" of all releases
# matching the condition, one per line (.tag_name and .prerelease are
# available). Works with release ids rather than tags because a tag can have
# more than one release (older releases were created by several parallel jobs).
list_releases() {
    gh api --paginate "repos/$GH_REPO/releases?per_page=100" \
        --jq ".[] | select($1) | \"\\(.id) \\(.tag_name)\""
}
