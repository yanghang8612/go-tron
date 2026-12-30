#!/usr/bin/env bash
# CI wrapper: run system_test_flows.sh, enforce PASS >= 30 and WARN <= 4.
set -uo pipefail

BASEDIR="$(cd "$(dirname "$0")/.." && pwd)"
PASS_MIN=30
WARN_MAX=4

output="$("$BASEDIR/scripts/system_test_flows.sh" --start 2>&1)"
child_rc=$?
printf '%s\n' "$output"

summary=$(printf '%s\n' "$output" | grep 'Results:' | tail -1)
pattern='Results: ([0-9]+) pass \| ([0-9]+) warn \| ([0-9]+) fail( |$)'
if [[ ! "$summary" =~ $pattern ]]; then
    echo "FAIL: missing or malformed Results summary" >&2
    exit 1
fi
pass=${BASH_REMATCH[1]}
warn=${BASH_REMATCH[2]}
fail=${BASH_REMATCH[3]}
echo "CI check: PASS=$pass (min=$PASS_MIN), WARN=$warn (max=$WARN_MAX), FAIL=$fail, child=$child_rc"

rc=0
if [ "$child_rc" -ne 0 ] || [ "$fail" -gt 0 ]; then
    rc=1
fi
if [ "$pass" -lt "$PASS_MIN" ]; then
    echo "FAIL: PASS count $pass < $PASS_MIN"
    rc=1
fi
if [ "$warn" -gt "$WARN_MAX" ]; then
    echo "FAIL: WARN count $warn > $WARN_MAX"
    rc=1
fi

exit $rc
