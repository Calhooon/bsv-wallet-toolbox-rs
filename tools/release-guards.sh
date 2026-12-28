#!/usr/bin/env bash
# What a release needs beyond its tag (#1034), decided from what the caller
# hands it, so its cases need no network and no repository.
#
#   tools/release-guards.sh <version> <changelog file> <registry status>
#
# <registry status> is the HTTP status of the registry's page for this crate's
# version (release.yml asks; a test passes it by hand): 404 says the version is
# free, 200 that it is published.
#
# It passes where the CHANGELOG holds a section headed `## [<version>]` with
# something in it and the registry does not hold the version; it prints
# `guards=ok` and exits 0. On a refusal it prints an ::error:: line and exits 1.
set -euo pipefail

if [ "$#" -ne 3 ]; then
  echo "usage: $0 <version> <changelog file> <registry status>" >&2
  exit 2
fi

version="$1"
changelog="$2"
status="$3"

refuse() {
  echo "::error::$*"
  exit 1
}

[ -f "$changelog" ] || refuse "no CHANGELOG at ${changelog}"

# The section runs from its heading to the next `## [` heading. The heading is
# the version in brackets, alone or followed by a space (` - 2026-12-27`).
read -r found lines < <(awk -v h="## [${version}]" '
  BEGIN { found = 0; lines = 0; on = 0 }
  index($0, "## [") == 1 {
    on = 0
    if ($0 == h || index($0, h " ") == 1) { on = 1; found = 1 }
    next
  }
  on && $0 !~ /^[[:space:]]*$/ { lines++ }
  END { print found, lines }
' "$changelog")

[ "$found" -eq 1 ] || refuse "the CHANGELOG has no section headed ## [${version}]"
[ "$lines" -gt 0 ] || refuse "the CHANGELOG's section for ${version} is empty"

case "$status" in
  404) ;;
  200) refuse "version ${version} is already on the registry" ;;
  *) refuse "the registry answered ${status} for version ${version}, neither published (200) nor free (404): run the release again" ;;
esac

echo "guards=ok"
