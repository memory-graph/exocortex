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
    POSTGRES_URL= GITHUB_TOKEN= LINEAR_API_KEY= EXOCORTEX_STANDALONE_RUNTIME= \
    CARGO_HOME="$work/no-cargo-home" \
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

# The legs gated on a token, a URL or an installed runtime run only where
# those exist, so the expected count is taken from the run itself: every
# phase line the summary prints must have a canary line in front of it.
phase_lines() {
  grep -c '^\[matrix\] *[0-9]*s  ' "$work/err"
}

# A healthy queue: every phase's canary answers, the matrix runs every
# phase and its summary names none.
rm -f "$work/count"
if ! matrix EXOCORTEX_SPAWN_CANARY_MAX_SECS=5; then
  fail "a healthy canary must not stop the matrix"
fi
canaries=$(grep -c "spawn-canary before " "$work/err")
ran=$(( $(phase_lines) - canaries - 1 ))
[ "$ran" -ge 25 ] || fail "the matrix ran only $ran phases; a leg went missing"
[ "$canaries" -eq "$ran" ] || fail "expected a canary before each of the $ran phases that ran, saw $canaries"
[ "$(cat "$work/count")" -eq "$canaries" ] || fail "the canary must run exactly once per phase"
# The four legs that wait on a token, a URL or an installed runtime used to run
# outside the phase list: no canary, and a stop blamed on the phase before.
[ "$(grep -c 'phase "live:' "$root/scripts/verify-release.sh")" -eq 4 ] \
  || fail "every live leg must run inside a phase"
grep -q "TOTAL (phases instrumented" "$work/err" || fail "the summary is missing"
if grep -q "STOPPED in" "$work/err"; then fail "a completed run must not name a stopped phase"; fi
# Both workspace test phases (compile and run, or compile and doctests),
# not the integration-gated compile sweep, which also says "cargo test".
test_phases=$(grep -c 'stub cargo nextest run --workspace\|stub cargo test --workspace --features' "$work/out")
[ "$test_phases" -ge 2 ] || fail "the workspace test phases did not both run (saw $test_phases)"
grep -q "live Postgres CDC suite UNEXECUTED" "$work/out" \
  || fail "a token-gated leg must say it did not run"
grep -q 'standalone attach suite UNEXECUTED\|stub cargo test -p exocortex-client --test standalone_wrapper' "$work/out" \
  || fail "the attach leg neither ran nor said it did not"

# A degraded queue from the start: the first canary refuses with the
# remediation, the matrix never reaches its first phase, and the summary
# names it.
rm -f "$work/count"
if matrix EXOCORTEX_SPAWN_CANARY_MAX_SECS=2 CANARY_SLEEP_AT=1 CANARY_SLEEP_SECS=30; then
  fail "a degraded queue must stop the matrix"
fi
grep -q "spawn canary FAILED before fmt" "$work/err" || fail "the refusal must name the phase"
grep -q "PUBLISH_VERIFY=ci" "$work/err" || fail "the refusal must carry the remediation"
grep -q "STOPPED in fmt (exit 1)" "$work/err" \
  || fail "the summary must name the stopped phase with its exit code"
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
if grep -q 'stub cargo nextest run --workspace\|stub cargo test --workspace --features' "$work/out"; then
  fail "the test phase must not start behind a degraded queue"
fi
[ "$(cat "$work/count")" -eq 4 ] || fail "the canary must stop at the first refusal"

# The opt-out still skips the canary on every phase.
rm -f "$work/count"
matrix EXOCORTEX_SKIP_SPAWN_CANARY=1
[ ! -e "$work/count" ] || fail "EXOCORTEX_SKIP_SPAWN_CANARY=1 must skip every canary"

echo "verify-release-canary: ok (canary before each of the $ran phases that ran, wedge caught before the test phase)"
