#!/usr/bin/env bash
# Deletes the GitHub releases (and their assets) that are marked as
# pre-release and belong to a version, e.g. for v1.6.0: v1.6.0-alpha.1,
# v1.6.0-rc.3, ... The git tags are kept.
#
# usage: delete-prereleases.sh [--dry-run] <tag>
set -euo pipefail
# shellcheck source=.github/scripts/prereleases-common.sh
source "$(dirname "${BASH_SOURCE[0]}")/prereleases-common.sh"

dry_run=false
if [[ "${1:-}" == "--dry-run" ]]; then dry_run=true; shift; fi
tag="${1:-}"
require_version_tag "$tag"

# "<tag>-" rather than just "<tag>", so v1.6.1 does not match v1.6.10-rc.1
releases=$(list_releases "(.tag_name | startswith(\"$tag-\")) and .prerelease")
if [[ -z "$releases" ]]; then
    echo "No pre-releases to delete for $tag in $GH_REPO"
    exit 0
fi
while read -r id release; do
    if $dry_run; then
        echo "would delete release $release (release id $id)"
    else
        echo "deleting release $release (release id $id)"
        gh api --method DELETE "repos/$GH_REPO/releases/$id"
    fi
done <<< "$releases"
