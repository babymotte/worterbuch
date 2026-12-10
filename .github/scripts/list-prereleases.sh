#!/usr/bin/env bash
# Lists all releases that are marked as pre-release, newest first, as
# "<tag> (release id <id>)". Releases with a '-' in the tag that are not
# marked are not listed; find those with check-prereleases.sh.
#
# usage: list-prereleases.sh
set -euo pipefail
# shellcheck source=.github/scripts/prereleases-common.sh
source "$(dirname "${BASH_SOURCE[0]}")/prereleases-common.sh"

releases=$(list_releases '.prerelease')
if [[ -z "$releases" ]]; then
    echo "No pre-releases in $GH_REPO" >&2
    exit 0
fi
while read -r id release; do
    echo "$release (release id $id)"
done <<< "$releases"
