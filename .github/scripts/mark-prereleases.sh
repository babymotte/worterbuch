#!/usr/bin/env bash
# Marks the GitHub releases of all pre-releases of a version as pre-release,
# e.g. for v1.6.0: v1.6.0-alpha.1, v1.6.0-rc.3, ...
#
# usage: mark-prereleases.sh [--dry-run] <tag>
set -euo pipefail
# shellcheck source=.github/scripts/prereleases-common.sh
source "$(dirname "${BASH_SOURCE[0]}")/prereleases-common.sh"

dry_run=false
if [[ "${1:-}" == "--dry-run" ]]; then dry_run=true; shift; fi
tag="${1:-}"
require_version_tag "$tag"

# "<tag>-" rather than just "<tag>", so v1.6.1 does not match v1.6.10-rc.1
releases=$(list_releases "(.tag_name | startswith(\"$tag-\")) and (.prerelease | not)")
if [[ -z "$releases" ]]; then
    echo "No releases to mark for $tag in $GH_REPO"
    exit 0
fi
while read -r id release; do
    if $dry_run; then
        echo "would mark $release (release id $id) as pre-release"
    else
        echo "marking $release (release id $id) as pre-release"
        gh api --method PATCH "repos/$GH_REPO/releases/$id" -F prerelease=true >/dev/null
    fi
done <<< "$releases"
