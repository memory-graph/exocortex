# Publishing

Exocortex publishes to two surfaces: crates.io (the library crates) and
this repository (binaries via `cargo install --git`, plus Docker images
planned for `ghcr.io`).

## crates.io

All 14 crate names were verified available (2026-08-25;
exocortex-adapter-sdk joined with A1).

**PUBLISH_VERIFY=ci (REL5).** `scripts/publish.sh` normally demands a
full LOCAL `verify-release.sh` run before any upload. When the release
machine cannot complete one (a degraded macOS assessment queue wedges
freshly-built binaries' first exec — see the 0.5.2 incident and
verify-release.sh's spawn canary), `PUBLISH_VERIFY=ci
scripts/publish.sh` substitutes an attestation: `gh` must show a
completed-success `ci` workflow run whose headSha is the EXACT HEAD
being published with every gate shard green
(`scripts/ci-attestation.sh`; fail-closed — no green run on the exact
tree, no publish). The local matrix remains the default.

**Standalone runtime provenance (D59; D68 bump).** The darwin-arm64
packaged runtime's `falkordb.so` is our maintained FalkorDB fork
(`gregorydickson/FalkorDB`, rolling release `darwin-runtime-4.18`,
FalkorDB 4.18.11), fetched and pinned by SHA-256 in
`scripts/fetch-standalone-runtime.sh` exactly like the npm archive and
ghcr bottle digests — the stock module SIGILLs the store on macOS
(module forks over parked worker threads; the fork gates off every
fork site on darwin). D68 moved the pin off `darwin-runtime-4.16`
(4.16.9 crash-looped the live store: SIGILL on a parked thread-pool/cron
cond wait — a kernel psynch validation kill at the `__psynch_cvwait`
svc — roughly 107s after every start under node traffic with real data;
deterministic in a full-stack repro on copied production data, with an
empty store and synthetic clients immune; the 4.18 build survives the
identical repro indefinitely). The fork is SSPL-1.0;
`RUNTIME-MANIFEST.txt` carries the source offer and the pinned digest.
The linux-x64 runtime is unchanged (stock `@falkordblite/linux-x64`).
Bumping the module = update the digest in the fetch script; the fork's
CI proves the three fork-safety properties on every build.

**CI-side publishing (REL7).** `release.yml` now carries a `publish`
job: on a `v*` tag, after the builds and asset assembly, it runs
`PUBLISH_VERIFY=ci scripts/publish.sh` on a Blacksmith runner with the
registry token from the `CARGO_REGISTRY_TOKEN` Actions secret — the
token never touches the repo or a laptop, and a release completes
without the release machine being awake or healthy. The job polls the
attestation for up to 30 minutes to cover the race with the parallel
ci run on the same tag, then refuses. Local publishing via
`scripts/publish.sh` remains available and equally valid.

**Shipped in 0.4.1 (round-10)** — the SaaS adapters gain direct `chrono` +
`prost-types` deps (RFC3339 -> protobuf Timestamp; both pre-existing
workspace deps, recorded here per rule 9).

**Shipped in 0.4.1 (round-12)** — the compatibility fingerprint moves once
more, `9f92957f… → a427b3ad…`: D8's `Summarizes` kind moved from
mid-list to the END of dev-v1's declarations (kind local ids are
declaration-sequential; the mid-list insert renumbered every later
kind against v0.4.0 — only an append is a superset for stored
RelKindIds). Golden, study literal, AGENTS/CLAUDE, and the plan
updated in-commit. Three rule-9 records: `exocortex-dreams`
depends on `exocortex-wire` (D8: the deterministic abstraction row id
goes through the ONE canonical `signing::content_digest`, mirroring the
storage→wire precedent below); `exocortex-cluster` gains a `prost`
DEV-dependency (D10: the wire-fanout test decodes an additive-only
envelope); and `exocortex-api-client` becomes PUBLISHABLE with an ORDER
entry before `exocortex-client` (the published client crate depends on
it — a `publish = false` dependent's dependency can never resolve from
the registry, and the failure would have landed mid-release). The two
SaaS adapter binaries are now explicitly `publish = false` leaves.
Rolling upgrades are forward-only: `ProducerKind` is a serde enum with
no unknown-variant fallback, so a binary downgrade across a new kind
value fails closed at the persisted registry (every producer's Submit
rejected) rather than mislabeling provenance — roll forward, never
back, across a producer-kind addition.

**Shipped in 0.4.1 (LP1, the study pack)** — `exocortex-pack-study-v1`
joins the composed set in every binary: 7 memory types, 3 entity
types, 11 relationship kinds, rules L1-L3, no pack verbs in v1. The
compatibility fingerprint moves deliberately (4615018b… → 9f92957f…).
New ORDER entry after `exocortex-pack-dev-v1`.

**Shipped in 0.4.1 (D19, SaaS adapters)** — additive: the wire producer-kind
enum gains `SAAS_ADAPTER` (value 7 — older servers reject it
fail-closed, the correct rolling-upgrade behavior; no ontology
fingerprint move). New workspace members — `exocortex-api-client`
(the shared first-party hyper/rustls JSON+GraphQL client; no new
dependency: hyper 0.14 + hyper-rustls 0.24 + serde_json were already
workspace deps; published from round-12 because the published
`exocortex-client` depends on it), `exocortex-adapter-linear`, and
`exocortex-adapter-github` (`publish = false` leaf binary crates, not
ORDER entries; the standing adapter-crate policy below) — carry the
SaaS transcription path. Direct API credentials (LINEAR_API_KEY /
GITHUB_TOKEN) live in `.env.local`, never in manifests.

**Unreleased (round 12, iteration 7)** — the four D1 adapter leaf
binaries (`exocortex-adapter-parquet` / `-iceberg` / `-delta` /
`-postgres`) become explicitly `publish = false`, aligning their
manifests with the standing adapter-crate policy that always excluded
them from ORDER (their manifests could previously publish by mistake).

**0.5.4 (2026-11-02)** — the connect-everything patch release (D61–D63,
D65, D66, D68, D70, D71; one authorized compatibility fingerprint move:
`a427b3ad…ed9d` → `46282e1b…6554`). Payload since 0.5.3:

- **D61** — `Answers` widened to `(_, Question)`: anything may answer a
  Question (the authorized fingerprint move, full ritual in one commit);
  the org-wide open-questions query and the playbook convention landed
  with it.
- **D62+D63** — the ontology demand ledger (InvalidTypeTriple tallies
  surfaced per org) and `cargo xtask ontology-evolve` (the
  fingerprint-move ceremony as one command).
- **D65** — the standalone wrapper's owner-liveness watchdog: no more
  zombie wrapper/client pairs after node death; stale lock files
  self-heal.
- **D66 (GitHub #10)** — the SSE reseed permit is released after the
  seed scan: a third attached session hydrates instead of 429ing
  forever. This is the bug that kept killing every harness session on
  the long-lived 0.5.3 node.
- **D68** — the darwin-arm64 runtime moves to the fork's
  `darwin-runtime-4.18` (FalkorDB 4.18.11, `d8c6c04b…f50c`): ends the
  ~107s SIGILL crash loop; D60's residual class closes.
- **D70** — toolchain pin 1.85.0 → 1.87.0 (ctutils 0.4.4's
  RUSTSEC-2026-0385 floor); CI green again; the workspace
  `rust-version` floor follows.
- **D71** — kernel compatibility fix: graphs pinned before D61's
  widening now advance onto the widened triple (relational triple
  subsetting — `None` is the universe). Without it every pre-D61 graph
  refused to boot on a post-D61 binary (`FingerprintMismatch` with
  zeroed storage bytes); found live on the personal-org production
  graph after the D66 node restart.
- Also rides: D54 (`--verify` renders WAL-lock rows instead of dying),
  security bumps (tokio 1.53.3, ctutils 0.4.4, webpki 0.103.15→.16,
  and at cut time: zstd 0.13.4 / zstd-safe 7.4.0 / zstd-sys 2.1.2 for
  RUSTSEC-2026-0391, RUSTSEC-2026-0398, and the zstd-sys wasm-frame
  advisory — all three first seen in this cut's CI deny shard).

Release-note honesty: the local `verify-release.sh` matrix was
ATTEMPTED on `0d8d685` and wedged in the clippy phase — two
clippy-driver processes parked at 0% CPU for 30+ minutes, the box's
degraded assessment-queue condition (the REL6 class; the same
condition suspended the prior session's matrix). Per the 0.5.3
CI-side precedent the gate set runs in CI on the exact tree: the ci
workflow on the pushed sha and release.yml's
verify-release.sh-on-the-tag ("Mandatory correctness prerequisite").
Live Falkor/Redis matrix legs were NOT executed locally
(FALKOR_URL/REDIS_URL unset — skipped loudly). NOT executed anywhere:
Postgres CDC, GitHub/Linear adapter live suites (no credentials), the
compose chaos harness.

**0.5.3 (2026-10-18)** — the fork-safe-darwin-runtime release (D59; no
ontology fingerprint move, `a427b3ad…ed9d` unchanged; no new workspace
dependency; zero Rust code changes from 0.5.2 — the payload is the
packaged runtime and the release machinery). The darwin-arm64
standalone runtime now ships our maintained FalkorDB fork's module
(`gregorydickson/FalkorDB`, rolling release `darwin-runtime-4.16`,
SHA-256-pinned in `fetch-standalone-runtime.sh`): the stock module
SIGILLs the store one-to-two times per boot window because its
fork-GC timer, async-delete worker, and GRAPH.COPY all call
`RedisModule_Fork` over parked module threads on macOS; the fork
gates off all three on darwin, proven live by the fork's CI on every
build and by the exocortex release build's native runtime validation.
The supervisor's 0.5.1-era mitigations (ASYNC_DELETE no, the post-boot
fork quiesce window) remain as harmless belt-and-braces. Also rides
since 0.5.2: the release machinery itself — `PUBLISH_VERIFY=ci`
attestation (REL5), the spawn-health canary (REL6), and CI-side
crates.io publishing on tags (REL7); this is the first cut exercising
all three. Release-note honesty: live matrix legs were not executed
locally (the release machine's assessment-queue condition persists);
CI on Blacksmith carried the gate set on the exact tree, the darwin
build's native runtime validation executed the packaged runtime
(fork-safety properties), and D56/D57's live suites ran during their
fixes. NOT executed anywhere: Postgres CDC, GitHub/Linear adapter
live suites (no credentials), the compose chaos harness. The
linux-x64 runtime is unchanged (stock `@falkordblite/linux-x64`).

**0.5.2 (2026-10-14)** — the standalone-live-triage patch release
(D51-D53, D55-D57; no ontology fingerprint move, `a427b3ad…ed9d`
unchanged; no new workspace dependency). The set, in live-report
order: **D51** — project-visibility rows written in standalone backend
mode are readable from a new session (two stacking filters dropped
them: the standalone principal now grants the wildcard project scope,
and standalone-marked clients join it; the standalone restart budget
rides 3 → 512 — the "node stopped silently" symptom was budget
exhaustion under clustered SIGILLs, not a new crash class). **D52** —
SSE response headers flush before the seed scan (issue #8's
intermittent degraded sync: keepalives were withheld behind the scan,
past the client's stall window). **D53** — `--verify`'s store row no
longer false-REDs on a sibling data dir sharing a path prefix
(whole-path token matching). **D55** — a current client re-resolves a
replaced standalone owner (the attach record moved to
`exocortex_wire` as the one parse/validate shape; `end_session`
retries once with re-signed successor credentials; the SSE loop
adopts the successor between reconnects with a forced full reseed).
**D56** — the hydration state counts are single-pass (the
aggregate-then-rescan Cypher was O(rows^2) in FalkorDB; at ~2.5k
relationship assertions it crossed the falkordb client's hidden 500ms
response timeout and every hydration on the org died as an opaque
connection error — the loanlight-org graph was never poisoned; see
deviation 23 and row D58 for the client-side ceiling itself). **D57**
— an idle Dreams fire drain times out cleanly instead of logging a
TypeError once per second (BLMOVE's idle answer is a nil reply).
Also rides: REL4's gate-matrix wall-time levers (single-execution
trust + nextest-by-default; tooling only). Release-note honesty: the
falkordblite darwin-arm64 SIGILL-per-boot condition is unchanged from
0.5.1 (upstream rebuild remains the permanent fix; bounded restarts
and ingest retry ride through it). **This cut's gates were carried by
CI** (the D32 precedent): the local verify-release run was blocked by
a degraded macOS process-assessment path on the release machine —
every newly-built binary's first spawn wedged in dyld behind a
continuously busy syspolicyd (evidence: `codesign -v --force` itself
blocked 2m05s at zero CPU; nextest's test discovery sat 17+ minutes
per binary with Docker quit and load ~4; cached/assessed binaries
spawned instantly, isolating the fault to first-assessment). fmt,
clippy, fastembed-check, and the workspace test compile all ran green
locally before the wedge; CI ran the full gate set on the pushed
tree. NOT executed anywhere this cut: the storage-conformance live
Falkor leg and the Dreams live Redis-fire leg INSIDE a matrix (the
D56/D57 live suites themselves ran green against local scratch
stores during the fix, with stash-verified red pre-fix trees, and
D56's end-to-end ran on a scratch copy of the real loanlight-org
data dir; D51's live repro verification ran on the real personal
graph), the standalone attach suite, Postgres CDC, the GitHub/Linear
adapter live suites (no credentials), and the compose chaos harness.

**0.5.1 (2026-10-07)** — the store-crash-tolerance patch release
(D46/D46b/D46c; no ontology fingerprint move, `a427b3ad…ed9d`
unchanged; no new workspace dependency). Root cause, from the owner's
crash reports: the darwin-arm64 falkordblite runtime SIGILLs the
supervised store's parent whenever a module fork lands under in-flight
traffic (the fork corrupts a parked thread-do worker's condition
variable and macOS pthread traps it). D45 had removed the BGSAVE fork;
0.5.1 removes or rides out the remaining two. The supervisor now sends
`GRAPH.CONFIG SET ASYNC_DELETE no` over RESP after every store boot
(the only accepted form — not a load argument, and `0`/`false`/`off`
are rejected), and arms a 25-75s post-boot quiesce window that the
storage command paths and the Dreams fire-drain poller hold through,
so the undisarmable index-GC fork (~39-56s after boot; no load
argument, no runtime config, no Cypher option disables it) meets an
idle store instead of racing ambient node traffic. Ingest retries
transient store-connection failures (idempotent read + batch-key-
deduplicated commit, six attempts at a 2s gap) so a supervised restart
no longer fails an accepted end-of-session batch with an opaque
internal storage error. Verified live on the owner's personal graph:
end_session commits, LSN advances, backend_status stays
`degraded=false` across restarts. Release-note honesty: the runtime can
still SIGILL one-to-two times per boot window (instant-boot deaths plus
forks under ungated traffic) — the supervisor's bounded restarts and
the ingest retry ride through it, but the permanent fix is an upstream
falkordblite darwin-arm64 rebuild (npm ships only 8.2.3-falkordb.4.16.2
and .3); the live Falkor SLO, storage-conformance, Postgres CDC, and
GitHub/Linear adapter legs were not executed (no FALKOR_URL/
REDIS_URL/POSTGRES_URL/credentials), the compose chaos harness did not
run, and D46's real-graph reproduction and verification ran on the
owner's machine (this cut includes its fixes).

**0.5.0 (2026-10-06)** — the standalone-reliability release: the
D44–D49 cascade, round 14, and REL2. No ontology fingerprint move
(`a427b3ad…ed9d` unchanged); no new workspace dependency (the D44-S2
`libc` record predates this cut). New surfaces: the client-local
`exocortex.backend_status` MCP tool (degraded backends stamp reads with
a `sync` health object — a frozen snapshot never reads as live);
`--install-block <file>` (idempotent, version-marked instruction-block
install; `--dump-block` emits the markers); `--verify` grows four rows
(harness wiring RED-when-unwired, WAL org/user partition ledger,
store-process scan by distinct `--port`, stale port-file PING) and WAL
entries stamp their org/user partition. Standalone: concurrent sessions
ATTACH to the live node (`attach.json` endpoint+secrets, parsed-URI
loopback validation, gRPC liveness+fingerprint probe, owner credentials
+ per-session WAL slot) — one store per data dir by construction; the
supervised store runs behind a watchdog in its own process group with an
exclusive data-dir flock, every redis-plane consumer reconnects after a
supervised restart, and the D45 root cause is fixed (the `--save 1 1`
BGSAVE fork SIGILLs the parent over a loaded graph — supervised stores
disable the RDB snapshot; AOF everysec carries durability). All ten
binaries log WARN by default (RUST_LOG still overrides). Tooling: the
gate matrix is per-phase instrumented, seam suites reuse the workspace
feature build, and CI runs as four parallel shards (wall ~17min vs
~40min). Issues #2/#3/#5/#6/#7 closed. Release-note honesty: the live
Falkor SLO + storage-conformance Falkor/Redis legs, Postgres CDC, and
the GitHub/Linear adapter suites were not executed (no FALKOR_URL/
REDIS_URL/POSTGRES_URL/credentials); the compose chaos harness did not
run; D45's real-data diagnosis ran on the owner's machine (this cut
includes its fix).

**0.4.1 (2026-09-09)** — the agent-pilot release: the SaaS adapter
family, the study pack, and the round 10-12 hardening. New publishable
crates: `exocortex-api-client` (ORDER entry before `exocortex-client`)
and `exocortex-pack-study-v1` (ORDER entry after `exocortex-pack-dev-v1`).
New `publish = false` leaf members: `exocortex-adapter-linear`,
`exocortex-adapter-github`. Additive wire change: producer-kind enum
value 7 (`SAAS_ADAPTER`). `exocortex-client` additionally ships the
`exocortex-cli` binary (reads over the HTTP ops, writes over the agents'
signed path). The composed ontology compatibility fingerprint moved
from v0.4.0's `2c3ec388…5c23` to `a427b3ad…ed9d` through three
authorized superset moves (D8's `Summarizes` kind, LP1's study pack,
round 12's Summarizes-to-end correction restoring append-only kind ids).
Rounds 10-12 (~50 verified fixes) harden the adapter family end to
end — the never-written resume cursor, window/boundary arithmetic,
per-batch edge ceilings with bounded slicing, fetch-bound truncation
ceilings, composite foreign closing-ref identity, createdAt-anchored
valid_from, reindex's optimistic LSN recheck, Dreams abstraction
idempotency and access-scope partitioning, and the publish guard over
build-deps.
**0.4.0 (2026-09-02)** — the data-breadth and surface wave, additive
throughout: wire gains the `projection` module (the canonical
declared-projection schema digest every table-flavored adapter and the
ingest boundary share, D1) and the `Rights` block on `MemoryDraft`
(proto field 11, D24, serde-defaulted so pre-D24 rows deserialize as
absent); the kernel gains `memory::Rights` with the computed egress
verdict (licence AND consent, fail closed) and rejects
retention-before-valid at materialization; the adapter SDK mock
enforces the §18.6 widths and the full TABLE-flavor contract
(declared projection, canonical schema hash, rewind refusal); the
client gains the EOF-draining stdio reader (D27) and self-contained
MCP tool schemas (D28); the server gains the read-only explorer at
`/explorer` (PX5), the opt-in `otlp` metric-export feature (D6), and
the corpus exporter's row-rights-computed egress verdict (D24); the
packaged standalone runtime carries the D29 supervisor/path fixes.
The ontology compatibility fingerprint is unchanged. New workspace
members since 0.3.0 — `exocortex-adapter-table`, the
parquet/iceberg/delta/postgres adapter crates, and
`exocortex-entity-resolution` (`publish = false`) — are leaf tool
crates, not ORDER entries (the standing adapter-crate policy below:
they are `publish = false` leaf members).
**0.3.0 (2026-08-31)** — the adapter-contract wave, additive throughout:
wire gains the `Preflight` and `GetValidationManifest` RPCs and the
validation-manifest module (+`serde_json`, recorded below); the SDK
gains `AdapterSession::preflight` and the manifest interpreter; the
operation registry gains `preflight_batch` and `resolve_contradiction`
(+`prost-types`); the server gains `--export-corpus` (+`async-trait`
handle); the wire producer-kind enum gains `EXTRACTED` (value 6 — older
servers reject it fail-closed, the correct rolling-upgrade behavior).
The ontology fingerprint is unchanged: no pack content moved.
**0.2.2 (2026-08-27)** — memory backup/restore (`--export`/`--import`). Crates share one workspace version and
must publish in dependency order. The supported entry point is the fail-closed
repository script:

```sh
PUBLISH_VERSION=0.4.1 scripts/publish.sh
```

It refuses dirty manifests/lockfiles, mixed package versions, and an
ORDER crate whose regular, build, OR dev dependencies name a workspace
member that is not published earlier (a `publish = false` member can
never satisfy a published dependent; forward DEV-deps are refused with
the remedy named — `STRIP_CRATES` members get their member dev-deps
stripped for the publish window instead); it runs the full mandatory
correctness prerequisite before changing a manifest or contacting
crates.io, publishes without `--no-verify`, and restores temporary
dev-dependency edits byte-for-byte. Unrelated worktree changes are
neither rejected nor touched. Its disposable regression is
`bash scripts/tests/publish.sh`.

Manual equivalent (order matters — same-batch path deps are fine, but a
crate must exist on crates.io before its dependents verify):

```
exocortex-kernel
  -> exocortex-pack-dev-v1, exocortex-pack-study-v1, exocortex-pack-mortgage-v1, exocortex-wire
  -> exocortex-api-client
  -> exocortex-adapter-sdk
  -> exocortex-storage
  -> exocortex-cache, exocortex-reasoning
  -> exocortex-cluster
  -> exocortex-dreams
  -> exocortex-ingest, exocortex-ops
  -> exocortex-server, exocortex-client, exocortex-worker
```

Per crate: `cargo publish -p <name>` (run from the repo root so the
workspace license/repository metadata applies).

`xtask` is `publish = false` — it is build tooling and never ships.

## Downgrade posture

Rolling upgrades are forward-only. Persisted serde payloads (the source
registry's `producer_kind`, `props_json`) decode newer enum values only
on the binary that knows them; a rollback across a producer-kind
addition fails closed (the whole registry read errors, ingest rejects)
instead of mislabeling provenance. Never roll a node back past a
serde-visible enum addition — roll forward.

## Requirements already in place

- Workspace `license = "AGPL-3.0-or-later"` + committed `LICENSE`
- Every crate inherits `repository.workspace = true` (memory-graph/exocortex)
- Every crate manifest carries a `description`
- Internal deps use `path + version` (crates.io rewrites to the registry
  version at publish)
- `exocortex-storage` depends on `exocortex-wire` only to reuse the canonical
  signing-owned content digest for durable Dreams settlement effect identity;
  this prevents a second checksum implementation at the storage boundary.
- `exocortex-ops` depends on `steel-core` (PX2) to execute pack-registered
  Function `scheme` bodies through the same embedded interpreter the
  reasoning crate's explain engine uses; JSON is native at this operation
  boundary, and CR-8 keeps the reasoning crate's rule path
  serialization-free. No new workspace-external dependency: `steel-core`
  was already a workspace dependency of `exocortex-reasoning`.
- `exocortex-adapter-git` (D18) adds NO new external dependencies: it
  shells out to the local `git` binary (offline, deterministic) and
  rides `exocortex-adapter-sdk` + `blake3` (both already workspace deps);
  `tempfile` is a dev-only test fixture dependency. It publishes
  independently of the server (adapter crates are leaf binaries).
- **D1 table-reader decision (recorded 2026-09-02 per rule 9, before
  the dependency landed):** the parquet-dir flavor reads through
  apache-arrow-rs — `parquet` plus the `arrow-array`/`arrow-cast`/`arrow-schema`
  crates it interoperates with, exact-pinned to the 59 line
  (rust-version 1.85, exactly the workspace toolchain floor; later
  arrow lines can raise their MSRV the way `image` 0.25.6 did, so the
  pins are exact, the fastembed/image precedent). **Security bump
  (2026-12-03, plan row D76):** the four pins moved 59.3.0 → 59.3.3 for
  RUSTSEC-2026-0595 (parquet wrote bloom filters as plaintext under
  encryption); `parquet` 59.3.3 requires the arrow crates on the same
  patch, and the 60 line needs Rust 1.88. Default features keep
  the stock codecs (snap/brotli/deflate/lz4/zstd) so real-world files
  read without surprises. Alternatives, recorded so they are not
  relitigated: `duckdb` (C++ binary surface in a leaf adapter; also
  deny.toml-banned as the kernel-boundary defense), `iceberg`/`deltalake`
  (the catalog flavors are later D1 milestones, deny.toml-banned until
  the adapter that owns them ships — revisit then with a scoped,
  reasoned exception), `polars` (a lazy compute engine where a
  schema-faithful reader is needed). The crates live ONLY in
  `exocortex-adapter-parquet` — a leaf binary crate like the git
  adapter, never in the kernel (R-I4/CR-26) or the SDK; it is a
  workspace member but not an entry of `scripts/publish.sh` ORDER
  (adapter crates are not crates.io release items — every adapter
  crate is `publish = false`).
- **D1 iceberg-flavor dependency record (2026-09-02, before the
  dependency landed):** the iceberg adapter reads the format DIRECTLY
  — `metadata.json` via serde_json, manifests via `apache-avro`
  exact-pinned to 0.21.0 (rust-version 1.85.0, exactly the workspace
  floor; the same exact-pin discipline as the arrow 59 line), data
  files via the existing pinned parquet stack, and Avro deflate blocks
  via `flate2` (already in the tree; declared directly because the
  adapter inflates manifest blocks itself). The official `iceberg`
  crate stays deny.toml-banned BY CHOICE, not by omission: it drags a
  catalog/REST client surface and a second arrow line into a leaf
  binary that needs neither, and its manifest reader is unnecessary
  beside a spec-faithful direct reader — apache-avro alone cannot read
  real v2 manifests anyway (Iceberg v2 keys partition struct fields by
  field-id strings like "1000", which Avro's name grammar forbids and
  apache-avro's parser rejects; the adapter frames the object
  container itself, sanitizing the embedded writer schema's names
  order-preservingly, and decodes positionally). One recorded
  transitive correction: `bon` 3.10.0 (via apache-avro-derive)
  requires rustc 1.88 and is held to 3.9.3 (rust-version 1.59) in
  Cargo.lock; darling 0.24.x falls away entirely at that pin. All of
  it lives ONLY in `exocortex-adapter-iceberg` — leaf crate, never
  kernel or SDK, not a `scripts/publish.sh` ORDER entry.
- **D1 delta-flavor dependency record (2026-09-02):** the delta
  adapter adds NO new external dependency — the Delta transaction log
  is JSON (`serde_json`) and parquet checkpoints/data files (the
  pinned arrow stack), both already workspace pins, and it lives ONLY
  in `exocortex-adapter-delta` (leaf crate, never kernel or SDK, not a
  publish.sh ORDER entry). The `deltalake` crate stays deny.toml-banned
  BY CHOICE, recorded here so it is not relitigated: it drags a
  datafusion-grade engine and its own arrow line into a leaf binary
  whose job is a schema-faithful bounded transcription, and the
  classic log (JSON commits + parquet checkpoints, reader protocol <= 2,
  no deletion vectors, no column mapping) is fully specified. Those
  protocol boundaries are enforced fail-closed in the reader — see the
  crate's suite — rather than absorbed by an engine dependency.
- `exocortex-pack-mortgage-v1` is a workspace dependency of the server,
  client, xtask, and ops (dev) so its verbs ride the one operation
  registry in every linked binary (PX2 §4.3); it is the second pack and
  publishes in the pack wave alongside dev-v1.
- `cargo publish -p exocortex-kernel --dry-run` passes (verified:
  packages, compiles from the packaged tarball, uploads cleanly)

The release archive's only non-Cargo runtime dependency is the official
`@falkordblite/{linux-x64,darwin-arm64}` package at
`8.2.3-falkordb.4.16.3`. It is required to satisfy the PRD's zero-setup
standalone topology: it supplies the matched Redis server and FalkorDB module
that the existing supervisor launches. `scripts/fetch-standalone-runtime.sh`
pins both platform archives by SHA-512; the application performs no runtime
download. The official package's license declaration and exact component
source/license coordinates ride the packaged `RUNTIME-MANIFEST.txt`.

## Binaries

- **Installer (primary)**: tag push (`git tag v0.4.0 && git push
  memory-graph v0.4.0`) triggers `.github/workflows/release.yml` —
  cross-platform release builds (macOS arm64 on `macos-15`, Intel on the
  native `macos-15-intel` runner, and Linux x64 on the `ubuntu-22.04`
  builder) for all four binaries (`exocortex-cli` since 0.5.6),
  sha256 checksums, and an
  auto-generated `install.sh` attached to the GitHub Release:

  ```sh
  curl -LsSf     https://github.com/memory-graph/exocortex/releases/latest/download/install.sh | sh
  ```

  The script resolves `latest` (or honors `$INSTALL_VERSION`), downloads the
  archive and its published SHA-256 file, refuses a mismatch before extraction,
  and installs into `$CARGO_HOME/bin`. Linux x64 and macOS arm64 archives also
  carry the SHA-512-pinned official `@falkordblite` Redis 8.2.3/FalkorDB
  4.16.3 runtime under `$CARGO_HOME/share/exocortex/standalone`; release CI
  first executes the extracted archive's wrapper and sibling runtime through
  the write/read/restart target — natively on `macos-15` (the runtime's
  darwin-arm64 module declares `minos 15.0`), and on Linux inside the
  digest-pinned `falkordb/falkordb` trixie userland because the runtime's
  redis-server needs glibc >= 2.38 while the ubuntu-22.04 builder (kept so
  the shipped binaries keep their own glibc 2.35 floor) has 2.35 (D29).
  The runtime is self-contained on macOS: the fetcher bundles the module's
  Homebrew dependencies (libomp, openssl@3 — pinned ghcr.io bottle blobs,
  the last arm64_sequoia builds at the macOS 15 floor) beside the module,
  and the supervisor points the store child's DYLD_LIBRARY_PATH at them,
  so no Homebrew install is required (D29).
  The runtime's floors are macOS 15+ / glibc >= 2.38 for mcp-standalone
  mode; the installer names them when its pre-install `redis-server
  --version` probe fails. Installer tests separately verify resolution
  from `$CARGO_HOME/share/exocortex/standalone`. macOS Intel ships client/backend
  binaries only because upstream has no self-contained x64 runtime (deviation
  19). No Rust toolchain or protoc required.
  The build and release jobs cannot start until `scripts/verify-release.sh`
  and the disposable publish regression pass on the tagged commit.
  CI and release builds install protobuf 28.3 from the upstream release ZIP
  through `scripts/install-protoc.sh`: the version and all supported-host
  SHA-256 values are committed, so neither a moving package repository nor an
  unchecked archive can change generated build inputs. The Docker build uses
  the same fixed Linux archives through BuildKit's `ADD --checksum`, performs
  no package-manager operation, and runs on digest-pinned Rust, BusyBox, and
  distroless non-root/CA-root images. This keeps compiler tools, extraction
  tools, runtime libraries, and trust roots independent of mutable package
  repositories while retaining readable image names beside their OCI index
  digests.
- **git install**: `cargo install --git
  https://github.com/memory-graph/exocortex --bin exocortex-node` (needs
  `protoc`)
- **ghcr.io** (planned): push the existing Dockerfile image as
  `ghcr.io/memory-graph/exocortex-node`

## exocortex-adapter-sdk

Workspace member; publishes right after `exocortex-wire` in
`scripts/publish.sh` ORDER. The `testing` feature (mock IngestService)
is off by default so downstream dep trees stay clean; adapter authors
opt in with `features = ["testing"]` for their own tests. New dev-deps
recorded with the crate: `tempfile` (adapter-sdk), `tar` + `flate2`
(xtask's wire-standalone gate), `axum`/`futures` optional under
`testing`, `exocortex-ingest` + `tonic` (exocortex-cluster, for the
OC-PRD rolling-upgrade acceptance test that drives a real IngestServer;
both already workspace dependencies, no new external crate).

`exocortex-server` directly depends on `axum-server` with its Rustls feature.
- **D44 supervisor dependency record (2026-09-30, per rule 9):**
  `exocortex-server` gains a direct `libc` dependency (workspace
  `0.2`, already in the lockfile transitively) for exactly two calls:
  `flock(2)` — the exclusive standalone data-dir lock, whose
  auto-release-on-process-death is the whole point (a stale lock file
  after a crash would refuse every future boot) — and `kill(-pgid)` —
  tearing down the supervised store's process group. No alternative
  without a new dependency exists in std; rejected: `fs2`/`fd-lock`
  (new crates for two syscalls), O_EXCL lockfiles (stale-lock handling
  after kill -9 reintroduces the failure class the lock exists to
  prevent).
- **D20 CDC dependency record (2026-09-02, per rule 9):** the
  Postgres CDC adapter uses `postgres-protocol` 0.6 (rust-version
  1.85, the exact floor) plus `fallible-iterator` 0.2 (the version
  postgres-protocol itself links) and the existing `bytes` — NOTHING
  else. Rejected, recorded so it is not relitigated:
  `pgwire-replication` (the purpose-built client) requires rustc 1.88
  against the pinned 1.85 floor in every published version;
  `tokio-postgres` 0.7 exposes no replication mode (no
  `replication=database` startup parameter, no CopyBoth), so a
  first-party MINIMAL replication session on postgres-protocol's own
  codecs and SCRAM machinery is the remaining correct option (the
  'W' CopyBothResponse frame is parsed locally because
  postgres-protocol's enum has no variant for it). Scope boundaries:
  SCRAM-SHA-256 only (cleartext/MD5 refused), no TLS in v1 (loopback
  / private-network Postgres — the Falkor live-leg pattern), wal2json
  format-version 2 as the decode plugin. All of it lives ONLY in
  `exocortex-adapter-postgres` — leaf crate, never kernel or SDK, not
  a publish.sh ORDER entry.

D21 (adapter-contract PRD) additions, all already workspace pins: the
`exocortex-wire` manifest module serializes its JSON through `serde_json`
(published dep list grows by that one crate); the SDK's `testing` feature
optionally gains `serde_json` for the canned manifest; `exocortex-ops`
gains `prost-types` (wire batch timestamps on the `preflight_batch`
operation); `exocortex-server` gains `async-trait` (the registry preflight
handle); `exocortex-ingest` dev-depends on `exocortex-adapter-sdk` for the
manifest-parity golden table. No new external crate anywhere.
The shared backend listener serves HTTP, SSE, and gRPC on one TLS socket;
Axum's built-in `serve` helper accepts only a plaintext `TcpListener`, so the
TLS listener is an explicit runtime dependency rather than application code
reimplementing certificate parsing and HTTP/2 negotiation.

`exocortex-server` also depends directly on `rustls` to select the Ring crypto
provider before constructing that listener. Transitive workspace consumers
enable both supported providers, so Rustls cannot infer one from the unified
feature set at runtime.

`exocortex-client` directly depends on Hyper and Hyper-Rustls for its SSE
subscriber. The client owns the incremental SSE framing so it can reject an
oversized event while bytes arrive; the former eventsource helper buffered an
entire attacker-controlled event before application admission could run.

The optional `exocortex-ingest/fastembed` feature exact-pins fastembed 5.2 and
does not enable its Hugging Face downloader. Releases package five files from
`Xenova/bge-small-en-v1.5` commit
`ea104dacec62c0de699686887e3f920caeb4f3e3`; Docker BuildKit, the release fetch
script, and the runtime all enforce the same SHA-256 digests. The server loads
only those verified in-memory bytes through fastembed's user-defined-model API,
stamps the full upstream commit on every vector, and fails closed without the
sidecar. `scripts/fetch-embedding-model.sh` builds the sidecar for release
archives, and `scripts/release-install.sh` installs it under
`${CARGO_HOME:-$HOME/.cargo}/share/exocortex/models`. There is no first-start
network acquisition or mutable-revision fallback.

Fastembed 3.14's hf-hub 0.3 path failed clean production startup with a
relative redirect. Moving to 5.2 provides the maintained offline
user-defined-model API used by the immutable sidecar; this PRD dependency
deviation is recorded in `docs/MILESTONE_REPORT.md`. Runtime artifact
verification uses the canonical `exocortex_wire::signing` SHA-256 helper; the
optional feature pins `image`
0.25.5 as a resolver constraint because fastembed 5.2 includes its image
surface unconditionally and later 0.25 patch releases exceed the pinned Rust
1.85 MSRV; Exocortex does not call the image API.

Fastembed's pinned ONNX Runtime download feature still selects `ort-sys`'s
build-time native-TLS downloader. The digest-pinned Bookworm builder supplies
and explicitly verifies `pkg-config` plus OpenSSL for that build-only path; the
distroless runtime image does not carry those tools.
