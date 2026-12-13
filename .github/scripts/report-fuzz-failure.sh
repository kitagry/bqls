#!/usr/bin/env bash
# Opens an issue for a failed fuzz run, or comments on the open issue that
# reports the same failure.
#
# Usage: report-fuzz-failure.sh <fuzz name> <log file>
#
# A failure is identified by its signature: the fuzz function and the first
# bqls function in the panic's stack, or the test file and line that failed.
# Inputs that fail in the same place share it even though their hashes differ.
#
# DRY_RUN=1 prints what it would do instead of calling gh.
set -euo pipefail

name=$1
log=$2
label=fuzz-failure
assignee=kitagry
run_url="${GITHUB_SERVER_URL:-https://github.com}/${GITHUB_REPOSITORY:-kitagry/bqls}/actions/runs/${GITHUB_RUN_ID:-0}/attempts/${GITHUB_RUN_ATTEMPT:-1}"

# The report starts at the first failure; earlier lines are progress output.
failure=$(sed -n '/^--- FAIL/,$p' "$log")
[ -n "$failure" ] || failure=$(tail -n 30 "$log")

input=$(grep -oE 'Failing input written to [^ ]+' "$log" | head -n 1 | sed 's/^Failing input written to //' || true)

# Up to the last "(" of the frame, so that a method keeps its receiver, as in
# pkg.(*T).Method, instead of being cut at "pkg.(".
frame=$(grep -oE 'github\.com/kitagry/bqls[^[:space:]]*\(' "$log" | head -n 1 | sed 's/($//' || true)
test_line=$(printf '%s\n' "$failure" | grep -oE '[A-Za-z0-9_]+_test\.go:[0-9]+: ' | head -n 1 | sed 's/: $//' || true)
if [ -n "$frame" ]; then
	where="panic in $frame"
elif [ -n "$test_line" ]; then
	where="failure at $test_line"
elif grep -q 'fuzzing process hung or terminated unexpectedly' "$log"; then
	where="fuzzing process hung or terminated unexpectedly"
elif ! grep -qE '^(FAIL|ok|PASS)' "$log"; then
	where="fuzzing did not finish within the step timeout"
else
	where="unknown failure"
fi
signature="$name: $where"
marker="<!-- fuzz-signature: $signature -->"

# The panic message or the failed check, then the stack from the first bqls
# frame on, without the indentation go test adds.
head_lines=$(printf '%s\n' "$failure" | grep -m 1 -E 'panic: |_test\.go:[0-9]+: |fuzzing process' | sed -E 's/^ +//' || true)
if [ -n "$frame" ]; then
	# From the log, not $failure: a crash of the go test process itself prints
	# no "--- FAIL" line, and the frame may be outside the tail kept for it.
	head_lines+=$'\n'$(grep -m 1 -A 9 -F "$frame(" "$log" | sed -E 's/^ {4,12}//')
fi
[ -n "$head_lines" ] || head_lines=$(printf '%s\n' "$failure" | head -n 15)

if [ -n "$input" ]; then
	input_line="\`$input\` (in the \`fuzz-$name-${GITHUB_RUN_ATTEMPT:-1}\` artifact of the run)"
else
	input_line="none was written (the failure is in the seed corpus, or the fuzzing process crashed)"
fi

body=$(cat <<BODY
$marker
A run of the fuzz workflow failed.

- Run: $run_url
- Fuzz function: \`$name\`
- Failing input: $input_line
- Signature: \`$signature\`

~~~~
$head_lines
~~~~

To reproduce, download the input from the run's artifact into the package's \`testdata/fuzz/$name/\` and run \`go test -run=$name/<file name>\`. Commit the input with the fix, so that \`go test\` keeps checking it.
BODY
)

if [ "${DRY_RUN:-}" = 1 ]; then
	gh() { printf 'gh'; printf ' %q' "$@"; printf '\n'; }
	existing=${DRY_RUN_EXISTING:-}
else
	gh label create "$label" --color B60205 --description "Found by the scheduled fuzz workflow" 2>/dev/null || true
	existing=$(gh issue list --label "$label" --state open --limit 100 --json number,body |
		jq -r --arg marker "$marker" 'map(select(.body | contains($marker))) | first | .number // empty')
fi

if [ -n "$existing" ]; then
	gh issue comment "$existing" --body "The same failure happened again: $run_url${input:+ (input \`$input\`)}"
else
	gh issue create --title "Fuzz failure: $name ($where)" --label "$label" --assignee "$assignee" --body "$body"
fi
