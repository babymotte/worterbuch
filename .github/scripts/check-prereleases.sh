#!/usr/bin/env bash
# Checks that every release whose tag has a suffix (e.g. v1.6.0-rc.3,
# v1.7.0-alpha.1) is marked as pre-release. Lists the ones that are not and
# exits with 1 if there are any; fix them with mark-prereleases.sh.
#
# usage: check-prereleases.sh
set -euo pipefail
# shellcheck source=.github/scripts/prereleases-common.sh
source "$(dirname "${BASH_SOURCE[0]}")/prereleases-common.sh"

releases=$(list_releases '(.tag_name | contains("-")) and (.prerelease | not)')
if [[ -z "$releases" ]]; then
    echo "All releases with a '-' in their tag are marked as pre-release in $GH_REPO."
    exit 0
fi

count=$(wc -l <<< "$releases")
while read -r id release; do
    error "$release (release id $id) is not marked as pre-release"
done <<< "$releases"
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    {
        echo "### $count release(s) with a '-' in the tag not marked as pre-release"
        echo
        while read -r id release; do echo "- \`$release\` (release id $id)"; done <<< "$releases"
    } >> "$GITHUB_STEP_SUMMARY"
fi
exit 1
