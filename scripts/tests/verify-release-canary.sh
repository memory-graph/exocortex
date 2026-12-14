#!/usr/bin/env bash
# REL12: the release matrix's spawn canary runs before every phase, and a
# run that stops says which phase it stopped in. Hermetic: every command
# the matrix runs is a stub, so this exercises the script's control flow
# and nothing else. The canary itself is forced on (it is darwin-only in
# the real matrix) and its "binary" is a stub rustc's shell script whose
# Nth first exec sleeps.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin"

cat > "$work/bin/cargo" <<'STUB'
#!/usr/bin/env bash
echo "stub cargo $*"
STUB

cat > "$work/bin/rustc" <<'STUB'
#!/usr/bin/env bash
out=""
while [ $# -gt 0 ]; do
  if [ "$1" = "-o" ]; then out="$2"; shift; fi
  shift
done
{
  echo '#!/usr/bin/env bash'
  echo 'n=$(cat "$CANARY_COUNT" 2>/dev/null || echo 0)'
  echo 'n=$((n + 1)); echo "$n" > "$CANARY_COUNT"'
  echo 'if [ "$n" -eq "${CANARY_SLEEP_AT:-0}" ]; then sleep "${CANARY_SLEEP_SECS:-5}"; fi'
} > "$out"
chmod +x "$out"
STUB
chmod +x "$work/bin/cargo" "$work/bin/rustc"

matrix() {
  # shellcheck disable=SC2086 -- the environment is the test's
  env PATH="$work/bin:$PATH" \
    EXOCORTEX_FORCE_SPAWN_CANARY=1 \
    CANARY_COUNT="$work/count" \
    "$@" \
    bash "$root/scripts/verify-release.sh" \
    > "$work/out" 2> "$work/err"
}

fail() {
  echo "verify-release-canary: $1" >&2
  echo "--- matrix stderr ---" >&2
  cat "$work/err" >&2
  exit 1
}

# Every phase the matrix names, less the two that belong to the
# runner branch this stub environment does not take.
phases=$(( $(grep -c 'phase "' "$root/scripts/verify-release.sh") - 2 ))

# A healthy queue: every phase's canary answers, the matrix runs every
# phase and its summary names none.
rm -f "$work/count"
if ! matrix EXOCORTEX_SPAWN_CANARY_MAX_SECS=5; then
  fail "a healthy canary must not stop the matrix"
fi
ran=$(grep -c "spawn-canary before " "$work/err")
[ "$ran" -eq "$phases" ] || fail "expected a canary before each of $phases phases, saw $ran"
[ "$(cat "$work/count")" -eq "$phases" ] || fail "the canary must run exactly once per phase"
grep -q "TOTAL (phases instrumented" "$work/err" || fail "the summary is missing"
if grep -q "STOPPED in" "$work/err"; then fail "a completed run must not name a stopped phase"; fi
grep -q "stub cargo nextest\|stub cargo test" "$work/out" || fail "the test phases did not run"

# A degraded queue from the start: the first canary refuses with the
# remediation, the matrix never reaches its first phase, and the summary
# names it.
rm -f "$work/count"
if matrix EXOCORTEX_SPAWN_CANARY_MAX_SECS=2 CANARY_SLEEP_AT=1 CANARY_SLEEP_SECS=30; then
  fail "a degraded queue must stop the matrix"
fi
grep -q "spawn canary FAILED before fmt" "$work/err" || fail "the refusal must name the phase"
grep -q "PUBLISH_VERIFY=ci" "$work/err" || fail "the refusal must carry the remediation"
grep -q "STOPPED in fmt" "$work/err" || fail "the summary must name the stopped phase"
if grep -q "stub cargo fmt" "$work/out"; then fail "no phase may run after a refused canary"; fi

# REL12's wedge: the queue answers the first canaries and degrades under
# the build phases' own fresh binaries. The canary before the test phase
# refuses there, and the test phase never runs.
rm -f "$work/count"
if matrix EXOCORTEX_SPAWN_CANARY_MAX_SECS=2 CANARY_SLEEP_AT=4 CANARY_SLEEP_SECS=30; then
  fail "a queue that degrades after the builds must stop the matrix"
fi
grep -q "spawn canary FAILED before test-workspace-compile" "$work/err" \
  || fail "the refusal must land before the test phase"
grep -q "STOPPED in test-workspace-compile" "$work/err" || fail "the summary must name the test phase"
if grep -q "stub cargo nextest\|stub cargo test" "$work/out"; then
  fail "the test phase must not start behind a degraded queue"
fi
[ "$(cat "$work/count")" -eq 4 ] || fail "the canary must stop at the first refusal"

# The opt-out still skips the canary on every phase.
rm -f "$work/count"
matrix EXOCORTEX_SKIP_SPAWN_CANARY=1
[ ! -e "$work/count" ] || fail "EXOCORTEX_SKIP_SPAWN_CANARY=1 must skip every canary"

echo "verify-release-canary: ok (canary before each of $phases phases, wedge caught before the test phase)"
