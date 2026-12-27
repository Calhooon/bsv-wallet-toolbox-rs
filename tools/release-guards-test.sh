#!/usr/bin/env bash
# The cases of tools/release-guards.sh, with the CHANGELOG and the registry's
# status passed by hand.
#
#   tools/release-guards-test.sh
set -uo pipefail

check="$(dirname "$0")/release-guards.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
pass=0
fail=0

cat > "$work/changelog.md" <<'LOG'
# Changelog

## [Unreleased]

## [0.14.0] - 2026-12-27

- A line of the release.

## [0.13.10] - 2026-11-28

### Fixed

- An older line.

## [0.13.9]

## [0.13.1] - 2026-01-01
- No blank line before it.
LOG

# expect <want: ok|refused> <refusal substring> <name> -- <args...>
expect() {
  local want="$1" text="$2" name="$3"
  shift 4
  local out status
  out="$(bash "$check" "$@" 2>&1)"
  status=$?
  if [ "$want" = ok ] && [ "$status" -eq 0 ] && [ "$out" = "guards=ok" ]; then
    echo "ok      $name"
    pass=$((pass + 1))
  elif [ "$want" = refused ] && [ "$status" -eq 1 ] && [[ "$out" == *"$text"* ]]; then
    echo "ok      $name"
    pass=$((pass + 1))
  else
    echo "FAILED  $name (exit $status): $out"
    fail=$((fail + 1))
  fi
}

log="$work/changelog.md"

expect ok "" "a version with its section, free on the registry" -- 0.14.0 "$log" 404
expect ok "" "a section with a subheading and a line" -- 0.13.10 "$log" 404
expect ok "" "a section whose first line follows its heading" -- 0.13.1 "$log" 404
expect refused "has no section headed ## [0.15.0]" "a version the CHANGELOG does not name" -- 0.15.0 "$log" 404
expect refused "has no section headed ## [0.14]" "a prefix of a version is not that version" -- 0.14 "$log" 404
# A CHANGELOG that names 0.13.10 and not 0.13.1.
{ grep -v -F "0.13.1]" "$log"; echo "## [0.13.10] - again"; echo "- a line"; } > "$work/longer.md"
expect refused "has no section headed ## [0.13.1]" "a longer version does not answer for a shorter one" -- 0.13.1 "$work/longer.md" 404
expect refused "section for 0.13.9 is empty" "a heading with nothing under it" -- 0.13.9 "$log" 404
expect refused "section for Unreleased is empty" "the unreleased heading with nothing under it" -- Unreleased "$log" 404
expect refused "is already on the registry" "a version the registry holds" -- 0.14.0 "$log" 200
expect refused "the registry answered 503" "the registry not answering" -- 0.14.0 "$log" 503
expect refused "the registry answered 000" "no answer at all" -- 0.14.0 "$log" 000
expect refused "no CHANGELOG at" "a missing CHANGELOG" -- 0.14.0 "$work/absent.md" 404

echo "release-guards: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
