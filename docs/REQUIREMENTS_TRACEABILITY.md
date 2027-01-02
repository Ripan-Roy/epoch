# Epoch Requirements Traceability

This register turns the prioritized catalog in [PRD.md](./PRD.md) into a delivery and verification index. It is intentionally terse: the PRD remains the source of semantic detail, while this document owns milestone, dependency, status, and evidence tracking.

Last synchronized with PRD version 0.3 on 21 August 2026.

**Published 2 January 2027.** [Beta.12](https://github.com/Ripan-Roy/epoch/releases/tag/v0.2.0-beta.12) passed the protected
native and public-SDK controller campaigns on `077ebc3`. All 516 receipts
independently verified. See the [release evidence](DELIVERY_CHECKLIST.md#release-checklist). The development history
below records earlier runs and the limits of each result at that time.

**Unreleased Stream work.** [Follow](REGIONAL_STREAM_SDK.md#follow-compatibility)
advances STREAM-004 and DX-001 with ordered, resumable single-shard reads.
Coverage includes pending transactions, exact Rust-to-SDK framing and a live
Python session. Mixed versions and bidirectional delivery remain open.

Historical security follow-up: the fresh October 26 audit requires patched
Zstandard throughout the Stream/Kafka/MySQL graph, not only the workspace's
direct dependency. The candidate preserves codecs/binlog, adds offline source
provenance and whole-graph contracts to local/CI/Docker gates, and synchronizes
RabbitMQ Java 5.37.0 conformance metadata. Legacy compressed vectors and focused
checks pass locally; fresh combined runtime and exact-main evidence remain
required. See [dependency security](DEPENDENCY_SECURITY.md). No PRD capability
or production gate is closed by this dependency migration.

Current bounded native CTRL-001/CTRL-002 chaos evidence: PR #149 merged at
`d8adf756568e8e27912d480a66185b45bb937ecf` and
[main CI](https://github.com/Ripan-Roy/epoch/actions/runs/37353098801) passed all
14 jobs, including both parallel three/five-controller fleets and the protected
aggregate. Its downloaded full artifact independently verifies with SHA-256
`8943c2c49aeff50b14528afa03df9bcee926f833afa7611846cf9a91ca33dffa`.
Both fleets retain 135 desired resources, 20/24 exact operation witnesses,
real stale-watch rejection, and matching four-profile digests after reopen.
[Main Pages](https://github.com/Ripan-Roy/epoch/actions/runs/37353099031) also
passed. This closes only the bounded **native** dedicated-chaos gate; protected
public-SDK delivery, retention/scaling/migration, and production gates remain.

Current bounded public-SDK local evidence: clean
`dc8e44f1340df7941817012a8561b69010ee40a3` completed both three/five-controller
fleets with Go, Java, and Python. The CLI exited zero and the independent full
SDK verifier passed all 516 checksum-bound artifacts. Manifest SHA-256:
`b2d91b5b489d851544fb7a14e3a8eb77a9b1a7e7a51bd355c594dc9f40a4d228`.
Each fleet retains all ten native owner and eleven generated-API checks plus
real SDK Catalog-leader lost acknowledgements, exact original-token outcomes
through every live controller, owner-watch reconnect, quorum/reopen recovery,
and stale `ABORTED` without ACK/reset. The saved Go/Java/Python checkpoints
385/388/386 expired below floor 392 in the three-controller fleet; 347/347/347
expired below floor 352 in the five-controller fleet. All three runtimes match
across fleets. `make check build` and fresh TLS/mTLS/three-language transport-loss
probes also pass at that source. This is local bounded evidence, not protected
SDK CI/Pages, complete CTRL-001/CTRL-002 or DX-001, native persistent data RPCs,
production readiness, or beta.12 publication. See [management SDK](MANAGEMENT_SDK.md).

Historical local progression: the clean `671fde4` tree passed
the dedicated owner-recovery subset with three and five concurrent Go
controllers, ten invariants per count, and fourteen verified artifact receipts.
Fully qualified HTTP item GET/DELETE now preserves tenant scope and managed
deletion; its regression was observed red before implementation, and the Go
race/vet/build checks pass locally. The clean `fed6b59` Rust candidate separately
passed the rebuilt, signed eight-invariant regional recovery campaign. These
local results alone do not close the full concurrent gRPC/batch/watch matrix,
public operation-retention, Catalog scaling/migration, or protected-main gates. See
[Control HA certification](CONTROL_HA_CERTIFICATION.md).

The clean `0f585ed` generated-client run also passed its eight API checks through
three-controller owner failure, quorum recovery, and all-voter/controller
reopen, retaining seventeen exact operation protobufs and 135 desired resources.
It failed near real history compaction on a fixture HTTP timeout, before the
stale-cursor or five-controller phases. The full candidate adds original-token
lookup binding after real Catalog-leader loss with pending caller responses,
exact bounded ambiguous-send retries, and a separate native-image CI gate.
The subsequent clean `19e0217` capture completed the full three/five-controller
runtime matrix: 42 owner/API check flags, both real Catalog-leader lost-ack
cases, 20/24 exact operation witnesses, 135 desired resources per fleet, four
matching profile digests per fleet, and real stale-watch rejection after the
history floor reached 29. Its original CLI exited on an object-versus-array
evidence-reader error. The regression-tested `e2e46e6` verifier correction now
independently validates that unchanged capture and all 32 artifact receipts;
the original source identity is preserved, not relabelled as a rerun.
The fresh clean `0f3c8d5` campaign now also exited zero and independently
verified all 32 receipts, 42 owner/API flags, both real Catalog-leader lost-ack
cases, 20/24 operation witnesses, 135 desired resources per fleet, and all four
profile digests per fleet. Full v2 initial-batch witnesses require exact
cross-controller responses/operations plus the 128-event creation history,
not a count of `replayed=false` replies. Real retained floors/latest cursors
were 5/4,100 and 27/4,122. Its canonical manifest SHA-256 is
`df40266cbe904c551b080c27ebed8a6ab35190b5fed13561052ecfb00ea761e9`.
Thirty-nine HA contract tests and eight soak/evidence tests pass locally.
At that capture, protected exact-head/main execution remained open; the current
native proof above now supersedes that limitation, not the other CTRL-001/
CTRL-002 retention, scaling, migration, and SDK requirements. See the linked
certification document for provenance and non-claims.

An additional Python SDK audit on 5 October 2026 ran
`PYTHONPATH=sdk/python/src mypy --strict sdk/python/src console/src/quickstarts/quickstart.py`.
It found 53 typing errors in six SDK modules, principally raw `Any` response
returns, plus route-constructor inference and a Cache factory annotation that
shadows a builtin type. The existing CI command checks the displayed quickstart
only and still passes; all 48 Python SDK unit tests pass. Full-package strict
typing and generated response types therefore remain open DX-001 work, not a
verified guarantee inferred from the quickstart check.

The separate SDK response-contract candidate follows that audit with real
response-shape validation rather than type suppressions: objects, object
arrays, empty replies, integer/boolean maps, and regional object results are
checked for both HTTP and custom transports. Duplicate-key, malformed JSON,
and non-finite-number responses fail without exposing payloads or silently
retrying uncertain mutations. All 57 Python tests and strict whole-package
typing across 13 source files pass locally. CI and local lint now select the
whole SDK. Clean `fb8d15b` additionally passed real standalone cross-language
smoke, including the live Java smoke, and an independently verified signed
eight-invariant regional campaign through all four profiles, profile-leader
losses, and same-volume reopen in 55,779 ms. Its canonical manifest SHA-256 is
`ac4ee00e14fcd9901aecea0cabe1ce19530f5e57282e2ddfa5b635ed8fef6cc1`.
Protected delivery evidence remains open; generated per-field response models,
management clients, and the rest of DX-001 are not claimed complete by this
shape-validation foundation. This separate SDK branch does not modify the
frozen control-HA PR or inherit its CI.

The same separate SDK candidate now includes a Go `ManagementClient` for all
seven generated RegionalAdmin methods. Its bounded allowlist, explicit
TLS/mTLS/loopback trust, original-deadline and token-preserving failover,
presence-aware requests, typed identity/outcome validation, conservative
unknown-outcome information, and explicitly acknowledged scanned-cursor watch
pass local client/contract tests. Every generated method additionally runs over
real TLS 1.3/mTLS loopback sockets, with wrong-bearer and missing-client-identity
denial, uint64 extrema, and remote watch cancellation. The full API example
compiles but is not executed against Catalog. This closes neither CTRL-001 nor
DX-001: public-SDK Catalog recovery evidence,
protected delivery and the
broader native contract/streaming/type matrix remain open. See
[management SDK candidate](MANAGEMENT_SDK.md).

Python management parity now has a pinned generated-contract foundation:
namespaced protobuf messages, typed gRPC stubs, optional runtime/dev extras,
exact regeneration checks, and shared Go/Python wire vectors for omitted/zero/
maximum uint64 delete preconditions. Eight binding regressions, all 65 Python
tests, and strict whole-package typing across 19 source files pass locally.
That clean binding-foundation result precedes the public client and is not
live RPC/failover/watch evidence by itself. CTRL-001 and DX-001 remain open.

The Python candidate now implements all seven public management calls with
frozen original tokens/OCC, a single bounded unary deadline, explicit endpoint
and trust validation, typed scope/governance/outcome receipts, conservative
mutation uncertainty, shared cancellation, and lazy explicitly acknowledged
scanned-cursor watches. Twenty-one real-gRPC regression groups pass locally,
including empty/filtered and uint64-extreme pages, semantic failures without
retry, exhaustion, stale refusal, and remote close. All seven calls also pass
against a Go TLS-1.3-only/mTLS fixture with bearer/anonymous denial and protocol
validation; Python CI explicitly enables this interpreter-dependent probe.
Python gRPC cannot independently select a TLS minimum, so the documented server
policy remains required. Exact Go/Java/Python examples are embedded in candidate
Pages, with the Python example included in whole-package strict typing.
Public-SDK Catalog recovery, protected delivery, native streaming, and
the full SDK/version matrix remain open; DX-001 is not closed.

The Java management candidate now also implements all seven calls, immutable
generated requests/receipts, full unsigned-64-bit cursor/OCC semantics, exact
governance/outcome validation, one-deadline bounded failover, caller cancellation,
defensive binary metadata snapshots, fixed-print exceptions, and explicitly
acknowledged manually flow-controlled watches. Seventeen new local regression
tests and the complete Java Maven lint/test/package gate pass. A required Java
CI probe executes all seven calls against Go over TLS 1.3/mTLS, denies wrong
bearer/missing identity/foreign CA and TLS-1.2-only servers, and proves remote
watch close. Pinned local Java generation has nine compiler-integrity,
safe-installation, non-mutating freshness/inventory, and required-CI tests;
all 61 generated files are byte-identical to the former remote output, without
using the remote Buf code-generation quota. Generated source alone is excluded
from application formatting/lint.
The exact displayed Java example compiles with `-Xlint:all -Werror`.
These are client contracts, not actual Catalog fault or protected-delivery proof.

The candidate now also contains private public-client fault probes for all three
languages and a loopback exact-command relay. A real-socket three-language matrix
passes with unchanged original token/explicit-zero OCC bytes and unknown outcomes
after transport loss. Probe tests cover durable file/directory-fsynced watch
checkpoints, atomic replacement, bounded plans, malformed requests, and shutdown.
The cross-language check explicitly requires all runtimes and never silently skips
the matrix. These acknowledged fixture-service tests are instrumentation, not
actual Rust Catalog fault certification; original-token resolution and retained
outcome/checkpoint comparison through Catalog/owner/quorum/reopen remain open.

The next SDK increment implements the owned actual-Catalog campaign plus an
independent verifier. Nineteen regression groups reject altered original bytes,
missing upstream acknowledgements, incomplete SDK phases, absent response
witnesses, non-monotonic/foreign watch pages, and omitted final verification.
The runner composes the complete native HA matrix with all three public clients,
exact original-token resolution at every live controller, owner watch reconnect,
quorum/all-voter recovery, and real expiration of saved application checkpoints.
This is implementation/contract evidence only until its frozen live campaign and
protected CI artifacts pass; CTRL-001/CTRL-002 and DX-001 remain open.

The first frozen SDK campaign (`ed23cd7`) passed all three public clients'
live preparation, then failed its first-receipt replay-flag assertion before
the SDK leader fault. Its manifest remains failed and owned fixtures cleaned
up. Actual receipts preserve the exact requested spec and generation, but can
carry `replayed=true` after the internal application-result read races commit,
as in the native maximum-batch contract. The next candidate retains those
receipts and instead requires the full durable original-token operation plus
the exact two contiguous generation-one creation events for every SDK batch.
Its new regression accepts reconstructed flags only alongside those exact
effect witnesses; it still rejects missing/altered creations.

The second frozen campaign (`8fde109`) passed all three public clients'
actual leader-loss original-token resolution, exact creation history,
owner-watch reconnect, quorum recovery, and full-reopen reads through every live
controller. It failed the stale-plan harness's incorrect expected code 9: Go,
Java, and Python all returned the documented Catalog `ABORTED` (10), with no
pages or checkpoint rewrite. The real retained floor was 397 and the saved
Go/Java/Python checkpoints were 373/376/374. Its failed artifact is preserved;
neither the five-controller SDK fleet nor final full certification passed.
New red-to-green regressions align both plan and verifier with `ABORTED` while
requiring the original expired cursor and no ACK. The CI candidate composes the
public SDK campaign into the existing parallel native fleet workers, requires
all runtimes, and independently seals both same-source/image/runtime artifacts.
That failed capture remains historical. The current complete local proof above
supersedes its local limitation; protected SDK delivery remains required.

Final independent-verifier review added five red-to-green regression groups:
full and isolated proofs must carry immutable image IDs and canonical frozen
source/image revisions; the complete proof also requires matching public SDK
runtime builds across fleets. Historical valid source/image revisions may
differ, and verification never relabels a capture as the current checkout.
All 33 combined SDK/native-full contract tests pass, and the stronger verifier
accepts the unchanged `dc8e44f` live manifest with the same checksum above.

## How to use this register

Status values are:

- **Complete** — the full requirement named by the row has implementation,
  tests, documentation, and feature-release evidence; broader related
  capabilities remain separate requirements.
- **Slice** — part of the foundational vertical slice. This means it is in the first implementation scope, not that its acceptance evidence already exists.
- **Planned** — assigned to a later milestone; implementation has not started.
- **Deferred** — intentionally outside the committed delivery milestones.

Evidence remains partial unless a row explicitly names a completed artifact.
Replace each remaining placeholder with a durable link to a test run,
model-check report, benchmark, drill record, conformance report, security
review, or release artifact. A feature is not complete merely because code
exists.

Milestones are:

| Code | Milestone | Window |
|---|---|---|
| M0 | Architecture and semantic freeze | Before implementation |
| M1 | Foundational vertical slice | Months 0–3 |
| M2 | Private alpha core | Months 4–8 |
| M3 | Private beta compatibility | Months 9–14 |
| M4 | Public beta managed service | Months 15–20 |
| M5 | Initial GA | Months 21–26 |
| M6 | North-star expansion | Months 27–36+ |
| D | Explicitly deferred | Dependency/customer threshold required |

Dependency gates are:

| Gate | Exit condition |
|---|---|
| G0 Semantics | Commit, ordering, lease, retry, expiry, transaction, compatibility, and error contracts are versioned. |
| G1 Foundation | Rust/Go workspaces, Protobuf boundary, common envelope, native API, deterministic test harness, and unsafe-code policy exist. |
| G2 Storage | Checksummed segmented log, recovery, snapshots, monotonic timers, and durable index rebuild pass fault tests. |
| G3 Consensus | Metadata consensus, quorum commit, epochs, fencing, placement, leader transfer, and repair pass model and chaos tests. |
| G4 Profile core | Cache, stream, queue, and routing state machines satisfy their native correctness suites. |
| G5 Trust | Identity, authorization, encryption, audit, quotas, redaction, and profile golden signals are enforced end to end. |
| G6 Compatibility | Named protocol/client versions pass conformance, differential, fuzz, and mixed-version tests. |
| G7 Data services | Transactions, schema registry, object tier, transforms, connectors, and checkpoint contracts are proven. |
| G8 Managed | Fleet reconciliation, safe upgrades, capacity reserve, autoscaling, metering, and support operations meet SLOs. |
| G9 Geo | Replication checkpoints, promotion, failback, loop prevention, residency, RPO, and RTO are proven in drills. |
| G10 Release | Signed artifacts, SBOM, packaging, migration, documentation, and support matrices are release-ready. |

The release path checks one repository version against Rust, Go, Java, Python,
and TypeScript metadata, accepts release tags only at the current `main` commit,
and keeps curated notes in the repository. Published `v0.2.0-beta.9` builds five
exact-tag, non-root multi-architecture OCI images on native amd64 and arm64
runners, inspects them in pull requests, assembles exact manifests from
immutable platform digests, generates per-platform SPDX SBOMs, attaches
provenance, and keylessly signs immutable manifests. Raw signed binaries,
package-manager distributions, installation matrices, migration support, and
production support limits remain open G10 work.

The protocol-compatibility candidate supplies partial G6 evidence. A separate
bounded Rust process translates a named RESP2/RESP3 string/counter/TTL and
hash/list/set/sorted-set subset plus all-or-nothing multi-set and transactions,
node-local Pub/Sub, durable Streams, Kafka idempotent producer/manual/classic-
group consumer APIs with bounded static identity reuse, and AMQP 0-9-1 durable
topology plus direct/fanout/topic/headers Queue publish/return/confirm/consume/
settlement into the fenced native regional ports.
Redis CLI 8.8.2, Kafka Java 4.3.2, and RabbitMQ Java 5.37.0 target the
real wire listeners; native adapter contracts separately prove bearer identity,
generation/tablet/term fences, routes, payloads, and responses. Parser/semantic
tests, all four Kafka compression paths, state-command-v8 idempotent batches,
the DX-007 versioned migration scanner,
the public matrix, Pages UI, and a fifth signed non-root OCI component are local.
Fresh fixture and combined real-regional evidence is required for the upgraded
RabbitMQ client; previous-version captures do not certify it. The regional-v2
campaign requires production behavior across these boundaries:
production node and gateway images must preserve binary Cache state plus atomic conditional
set/previous-value, atomic multi-set, structures, Redis transactions and durable
Streams-group state; Kafka CreateTime, ordered duplicate headers, replicated group
sessions/static identities/claims/checkpoints, and idempotent producer state; and
AMQP topic/headers routing, TTL, durable topology, named-DLX forwarding, `x-death`,
mandatory returns, confirms/leases/acks. All 21 checks must survive gateway replacement,
separate Cache/Stream/Queue leader and term changes, converged replicas, and all-voter
SIGKILL/same-volume reopen. A full Queue's committed rejection is never confirmed.
Protected execution remains required. Differential and fuzz
evidence, Redis Lua/functions and broader Streams behavior, Kafka simultaneous
duplicate-static-owner fencing/cooperative/new-group protocols and
transactions/control batches, arbitrary AMQP DLX fanout/transactions/AMQP 1.0,
MQTT, and performance parity remain open;
no G6 completion is claimed. See
[ADR-0049](adr/0049-core-protocol-semantics.md).

The trust slice supplies partial G5 evidence. The protected baseline has shared
fingerprint authorization, required operator TLS/mTLS, custom-CA/client
identities, `backup.create`, and AES-256-GCM semantic backups. The beta.10
candidate adds a strict shared OIDC policy v2, offline pinned Ed25519 token
verification with bounded lifetime and emergency revocation, and durable local
Go/Rust authorization journals. Allowed work waits for a canonical hash-chain
append and fsync; startup and tenant-filtered export verify every link, and a
detected failure becomes sticky. The contract/schema golden, boundary,
tampering, restart, deployment-path, and public-doc evidence is local pending
the full candidate gates. Discovery/JWKS refresh, broader token algorithms,
certificate issuance/revocation and mTLS role mapping, replicated policy/ACLs,
WAL/data-volume encryption, external KMS, acknowledged WORM retention, the
complete sensitive-event matrix, quotas, and production security operations
remain open. See [ADR-0048](adr/0048-oidc-and-durable-authorization-audit.md).

The segmented standalone WAL supplies partial G2 evidence: configured physical
rotation, checksummed v1 frames, single-writer ownership, global sequence
validation, manifest-bounded active-suffix repair, restart replay, durable
identity/topology checks, and crash-safe fresh-layout activation. Existing valid
single-file journals remain on the legacy writer and are not migrated. The
replicated core separately supplies a bounded canonical consensus checkpoint,
logical Raft-prefix compaction, checkpoint-plus-tail reopen, fixed-voter
snapshot catch-up, native state images for all five profiles, and atomic
physical EPRS reclamation. The regional runtime now schedules those local
checkpoints independently on every healthy catalog/profile voter after
configurable applied-index growth and publishes durable per-group boundaries.
The alpha-exit branch now composes Catalog plus all declared tablet checkpoints
through distributed quorum barriers, validates a bounded canonical artifact,
restores all five profiles into fresh journals, and schedules encrypted
operator backups with retention and immutable creation-time restore. One clean
live Kubernetes backup/restore digest proof passes locally. G2 remains open
because log-based semantic PITR, product-wide derived-index rebuild, external
tier providers, protected cloud-storage/RPO evidence, and general production
replica recovery are not implemented. Stream logical time/size/combined retention now
advances through a separate replicated v4 state transition; command v7 adds
key compaction and checksum-verified embedded historical objects. Command v8
adds atomic sequence-span producer batches without dropping v7 decode.
Product-wide retention governance remains open. Regional Streams materialize several independent
ordered shard tablets, publish one versioned cross-language UTF-8 key
partitioner, and bind logical shard identity outside compatibility-pinned
tablet/snapshot bytes. Expand-only allocation preserves existing tablets and
bumps the generation; split/merge and key remapping remain open. The
bounded EPRS and typed-profile recovery evidence is tracked separately below.

The shared clock now distinguishes wall and process-local monotonic time, and
hybrid-logical-clock tests cover backward wall jumps, remote observations,
persisted continuation, and overflow. The regional fixed-voter slice now adds
pure per-profile deadline indexes, automatic current-leader ownership,
deterministic consensus proposal identities, topology counters, and
cross-profile leader-loss/restart integration. General uncertainty handling,
timer scale evidence, dynamic/cross-region ownership, and deadline SLOs remain
open G2/G3 work.

The Stage 2 consensus slice supplies partial adapter and local stable-store
evidence: a fixed three-voter `raft-rs` group uses Epoch-owned types, bounded
versioned peer frames, restart-reconstructed proposal lookup, exact-duplicate
suppression, conflicting-payload fail-stop, SHA-256 applied-history digests,
and seeded `epoch-testkit` partition/delay/duplicate histories. EPRS v1 adds a
checksummed, fsync-backed `FileWal` journal for immutable identity, complete
`HardState`, normal entries, and applied/publishable checkpoints; unit tests
cover local reopen, suffix replacement, partial-tail repair, corruption, and
writer exclusion. Adapter tests reopen three voters with identical committed
history/digests, verify stable-barrier ordering, recover a post-append unknown
outcome, and publish commit-ahead-of-checkpoint recovery once. A separate
three-process smoke proves minority non-commit, partition healing, identical
receipts/digests, and one-voter plus all-voter `SIGKILL`/same-path reopen without
duplicate receipt publication. An opt-in node runtime adds bounded real HTTP
transport and opaque diagnostic status/propose/lookup endpoints. A mutually
exclusive experimental profile mode now applies either one typed,
single-partition Stream, Queue, or Event Bus ingress/outbox tablet or one
single-shard Cache tablet after commit. Startup installs a canonical native
image when present, then applies only the retained committed tail before
readiness; legacy histories still replay.
All four return bounded two-durable-voter evidence. The direct Event Bus profile
retains independent delivery intent and attempt state without running network
I/O; the regional runtime optionally layers the leader-owned signed webhook
worker described by ADR-0030 and always layers the source-leader Epoch
Queue/Stream worker described by ADR-0031. Neither path claims an atomic
cross-tablet transaction or arbitrary external business side effect. The executable gates
cover minority non-commit, leader rebinding, typed profile semantics, catch-up,
exact retry, convergence, and all-container `SIGKILL`/reopen. Public product
profiles remain standalone. The Stream mode additionally carries canonical
atomic batches through none/gzip/LZ4/Snappy/Zstd command frames with hard
decompression limits, correlated offsets, every-codec real-runtime reopen, and
an independent Python-gzip container proof while preserving command v1. Its
additive command v3 also replicates consumer-group next offsets, explicit
reset, caller-generation ownership fencing, committed business rejections,
lag/replay reads, three-runtime convergence, and container `SIGKILL` recovery
without changing v1/v2 evidence. The
regional boundary now adds safe leader
ReadIndex requests that require majority confirmation and local typed-profile
application; default regional reads expose exact barrier evidence, explicit
`local_stale` reads remain available, and a minority times out without
downgrade. Compatible EPSN v1/v2 checkpoints now fsync before local or received
installation. V2 binds canonical native state, rolling EPDG state, and a bounded
retry suffix; EPRS kind 4 atomically reclaims obsolete generations. The runtime
reopens with a committed tail and installs a lagging voter's typed state before
tail application. Automatic actor-serialized checkpointing now runs on every
healthy regional voter and is exercised across all 27 voter/group copies,
leader loss, catch-up, and all-node restart. G3 remains open for the exhaustive crash matrix,
membership and authoritative epoch transitions, follower read routing,
authenticated transport, dynamic placement/repair, model and chaos reports,
density, and performance. See [Consensus Feasibility Spike](CONSENSUS_SPIKE.md),
[ADR-0013](adr/0013-quorum-read-barriers.md),
[ADR-0015](adr/0015-stream-batch-compression.md),
[ADR-0016](adr/0016-stream-consumer-group-checkpoints.md),
[ADR-0023](adr/0023-stream-retention-policies.md),
[ADR-0024](adr/0024-stream-multishard-key-routing.md),
[ADR-0021](adr/0021-consensus-checkpoint-and-snapshot-installation.md),
[ADR-0022](adr/0022-profile-native-checkpoints-and-physical-reclamation.md),
[ADR-0028](adr/0028-automatic-regional-consensus-checkpoints.md),
[ADR-0029](adr/0029-stream-session-fenced-consumption.md),
[Consensus Checkpoints](CONSENSUS_CHECKPOINTS.md),
[Experimental Stream Tablet](STREAM_TABLET.md), and
[Experimental Replicated Queue Tablet](QUEUE_TABLET.md), and
[Experimental Replicated Cache Tablet](CACHE_TABLET.md), and
[Experimental Replicated Event Bus Tablet](BUS_TABLET.md). The Cache and Bus proofs are
still a fixed-topology internal milestone, not placement-aware public quorum
durability.

## Cache and State

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| CACHE-001 | P0 | Core scalar and collection types | M1 prototype → M2 | Complete | G0, G1, G4 | Canonical string/blob/counter/hash/list/set/sorted-set values and typed hash/list/set/sorted-set transforms pass bounds, type errors, atomic transactions, snapshots, digest convergence, EPRS replay, three-language SDK tests, and regional failover/reopen. |
| CACHE-002 | P0 | Key/default TTL and expiry events | M1 → M2 | Complete | G0, G1, G2, G4 | Key/default TTL, pure reads, active leader maintenance, explicit bounded maintenance, rollback clocks, volatile eligibility, expiry change records, leader loss, replay, and three-language APIs pass deterministic and regional recovery tests. Deadline and scale SLOs remain separate performance requirements. |
| CACHE-003 | P0 | Eviction policy family | M1 prototype → M2 | Complete | G0, G4, G5 | No-eviction and deterministic all-key/volatile LRU, LFU, random, and TTL policies enforce entry plus memory/cold byte caps. Tests cover committed access, canonical ties, atomic rollback, sorted victims, class isolation, snapshot/replay equivalence, materialized config, and real failover eviction. |
| CACHE-004 | P0 | Shard-local atomic operations | M1 prototype → M2 | Complete | G0, G3, G4 | One-to-128 distinct-key atomic transactions cover ordinary and advanced transforms, guarded mutations, success, type/version/revision/capacity rollback, exact replay, three-language builders, and regional failover/reopen. Product-wide concurrent-history reporting remains G3 evidence. |
| CACHE-005 | P0 | Pipeline, multiplex, batch, pool guidance | M1 → M2 | Complete | G1, G4 | Three SDKs expose all-or-nothing `AtomicBatch` plus a native one-request, one-to-128-item `Multiplex` with unique identities, request-ordered correlations, independent outcomes, envelope prevalidation, and exact replay. Docs require long-lived transport reuse and bounded concurrency; automatic coalescing/throughput SLOs remain performance work. |
| CACHE-006 | P0 | CAS, optimistic transaction, increment, fenced lock | M2 | Complete | G0, G3, G4 | Non-ABA version/missing CAS, transactions, checked increment/TTL, opaque rotating lease tokens, downstream fencing, guarded writes, stale-term admission, automatic expiry, leader loss, convergence, EPRS replay, and linearizable reads pass deterministic, three-language, and regional recovery suites. |
| CACHE-007 | P0 | Volatile, replicated-memory, quorum modes | M1 prototype → M2 | Complete | G0, G2, G3, G4 | Standalone volatile state remains separate. Regional creation accepts named `replicated_memory` or `quorum_durable`; the fixed-three-voter persisted path truthfully reports requested and achieved durability and explicit stronger fulfillment, with leader-loss/all-voter reopen evidence. Dynamic placement fault matrices remain separate G3/G8 work. |
| CACHE-008 | P1 | Snapshot, WAL restore, backup, PITR | M3 | Complete | G2, G5, G7 | Compatible Cache snapshots/EPRS restore plus a canonical checksummed 320 KiB artifact, published restorable window, digest/config/capacity validation, revision reconstruction, expired-value filtering, atomic restore, and fresh non-ABA versions pass corruption/PITR and regional failover tests. Managed schedules, encryption, catalogs, retention, and disaster-recovery orchestration remain MGD requirements. |
| CACHE-009 | P1 | Explicitly lossy Pub/Sub and patterns | M3 | Complete | G0, G4, G6 | Node-local exact-channel and `*`/`?` pattern subscriptions expose at-most-once/no-persistence/node-affinity semantics, bounded filters/payload/pending queues, drain-on-poll, overflow drops/counters, deletion, three SDKs, and regional execution. Durable use cases are directed to changes/Event Bus. |
| CACHE-010 | P1 | Durable mutation change stream | M3 | Complete | G2, G4, G7 | Replicated 1,024-record history covers mutations, expiry, eviction, and restore with monotonic sequence, explicit retention floor/stale-cursor rejection, snapshot/digest recovery, three SDKs, and regional failover/reopen reconciliation. |
| CACHE-011 | P2 | Bitmap, cardinality, probabilistic, geo types | M6 | Complete | G2, G4 | Bounded bitmap, HLL-like cardinality, Bloom/Cuckoo, and microdegree geo transforms/queries pass deterministic behavior, accuracy/membership, invalid-layout/capacity, snapshot, digest, transaction, SDK, and regional recovery tests. |
| CACHE-012 | P2 | JSON operations and secondary indexes | M6 | Complete | G2, G4, G7 | Bounded JSON pointer set/remove and exact canonical secondary indexes pass depth/size/pointer/document limits, upsert/remove consistency, snapshot rebuild validation, digest recovery, typed query, SDK, and regional failover tests. |
| CACHE-013 | P2 | Vector and hybrid search | M6 | Complete | G4, G7 | Bounded exact vector/text hybrid search validates finite dimensions, dimension consistency, metadata filters, deterministic ranking, upsert/remove, snapshot/digest recovery, SDKs, and regional failover. ANN recall/latency benchmarks are explicitly not claimed. |
| CACHE-014 | P2 | Flash/cold value tier | M6 | Complete | G2, G7, G8 | Per-resource cold byte caps and storage class are replicated; every voter fsyncs canonical per-key files after apply, removes stale files on delete/eviction/restore, rebuilds on recovery, integrity-checks cold reads, and publishes observed local-file timing as not an SLO. Canonical state remains in memory, so heap offload and production flash capacity relief are not claimed. |
| CACHE-015 | Deferred | Selected active-active CRDTs | D | Deferred | G0, G3, G9; named demand | Pending: CRDT convergence model and ADR |

## Stream Log

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| STREAM-001 | P0 | Partitioned append log and key routing | M1 prototype → M2 | Slice | G0, G1, G2, G4 | Regional resources materialize one independently replicated ordered tablet per shard. Discovery publishes versioned unsigned FNV-1a 64 over UTF-8 with event-ID fallback and shard count; Rust/Go/Java/Python vectors agree. SDK keyed append pins resource generation, logical shard identity is externalized without changing canonical partition-0 command/snapshot bytes, and expand-only catalog changes preserve existing tablets while allocating new shards. Pending: virtual shards, hot-key mitigation, and production scale/fault tests. |
| STREAM-002 | P0 | Time/size/combined retention | M1 basic → M2 | Slice | G0, G2, G4 | Canonical command v4 replicates complete record-count, compact-JSON-byte, and inclusive-age policies without changing v1/v2/v3 bytes. Deterministic core/tablet tests cover exact boundaries, combined oldest-first deletion, oversized-record rollback, dedupe reclamation, monotonic time, digest convergence, native snapshot restore, and earliest-deadline selection. Direct/regional routes and Go/Java/Python clients retain explicit configure/maintain/observe. The regional current leader proposes due idle maintenance automatically; keyed compaction/tombstones and transparent immutable historical fetch are now covered by STREAM-009/010. Pending: namespace/legal-hold governance, timer scale/SLO evidence, and broader fault matrix. |
| STREAM-003 | P0 | Consumer groups, offsets, lag, reset/replay | M2 | Slice | G0, G2, G3, G4, G5 | Canonical v3 commands replicate each shard's next offset, explicit reset, lag/replay, and owner fencing. V5 shard-zero sessions add durable membership, expiry, monotonic generation, and deterministic assignment. V6 claims preserve each assigned shard's offset while installing a bounded monotonic session fence; exact-member/generation fetch and commit reject stale owners. Go/Java/Python pin resource generation, pre-plan at most 4,096 bridges, claim every shard with deterministic keys, and revalidate the coordinator. STREAM-008 adds atomic same-tablet output-plus-offset commit and STREAM-012 adds bounded push/dedicated long poll. Pending: cooperative revoke acknowledgement, member-bound authorization/audit, generated response types, scale/fairness, and production fault matrix. |
| STREAM-004 | P0 | Partition order and acknowledgement policy | M1 prototype → M2 | Slice | G0, G2, G3, G4 | Local fsync-before-apply plus experimental fixed-voter majority-before-local-profile-apply receipts (`durable_voter_acks=2`), minority non-commit, ordered offsets, semantic retry/rebinding, and conflict tests; pending: placement-aware public/multi-policy durable ack matrix |
| STREAM-005 | P0 | Zone replication, election, ISR visibility | M1 prototype → M2 | Slice | G2, G3, G5 | Fixed-voter deterministic histories plus typed real-runtime/container leader replacement, old-voter catch-up, and all-voter `SIGKILL` replay; pending: placement domains and authenticated replica/ISR visibility |
| STREAM-006 | P0 | Batching and required compression paths | M2 | Slice | G2, G4, G6 | Canonical command v2 carries bounded atomic batches through `none`, gzip, LZ4 frame, Snappy framed, and Zstd frame paths; strict unit/golden/malformed/bomb tests and real three-runtime commit/retry/rebuild preserve v1 bytes/digests. Go/Java/Python regional clients expose one explicit-shard atomic operation with canonical none/gzip encoders, exact caller frames for all five codecs, and exact-frame/idempotency retry. Cross-language unit and published-source tests plus the Python post-leader-loss batch, catch-up, and all-node recovery campaign pass protected alpha.7 CI. Regional responses externalize the target logical shard. Pending: stable bidirectional Produce, producer auto-batching and negotiation, cross-shard planning, non-atomic partial results, fuzz corpus, and matched compression benchmarks |
| STREAM-007 | P1 | Idempotent producer sequencing | M5 | Complete | G2, G3, G7 | Replicated producer epochs, contiguous sequences, payload conflict, 256-entry exact retry history, fencing, canonical snapshots, real three-voter commit, and full-cluster reopen pass. Go/Java/Python preserve the complete unsigned-64-bit epoch and sequence contract. State command v8 adds an atomic sequence-span batch while preserving v7 decode; Kafka `InitProducerId` and idempotent Produce map to it. |
| STREAM-008 | P1 | Transactions, atomic offsets, read-committed | M5 | Complete | G0, G2, G3, G7 | Bounded tablet-local transactions atomically expose up to 128 records and one consumer offset. Pending/aborted visibility, read committed/uncommitted, exact retry, push wakeup after commit, snapshot reinstall, and real quorum recovery pass. Cross-shard/external-sink atomicity is not claimed. |
| STREAM-009 | P1 | Key compaction and tombstones | M3 | Complete | G2, G4, G7 | Deterministic compaction keeps the latest committed keyed value and unkeyed records, removes aborted/superseded values, expires null tombstones inclusively, preserves offset holes in v2 snapshots, and requires compaction before immutable tiering. |
| STREAM-010 | P1 | Object-tier historical fetch | M3 | Complete | G2, G5, G7 | Bounded immutable objects retain exact covered ranges, canonical record bytes, and SHA-256 checksums. Isolation-aware reads verify and merge historical plus hot records; corruption, overlap, compaction order, aborted history, snapshot, quorum, and restart tests pass. Alpha bytes remain embedded in replicated state; external-provider outage/SLO evidence is a production gate. |
| STREAM-011 | P1 | Partition advice and online expansion | M3 | Complete | G3, G5, G8 | Pure record/byte density advice returns expand-only targets. Catalog tests reject decreases, preserve existing tablet/group identities, allocate only new shards, bump generation, materialize/reopen expanded shards, and generation-pin SDK keyed writes across races. Scale/availability SLO reporting remains operational evidence. |
| STREAM-012 | P2 | Push, pull, isolated-bandwidth consumers | M6 | Complete | G4, G8 | Pull, shared push long poll, and consumer-identified dedicated long poll are strict bounded APIs. Separate notification lanes, transaction-visibility wakeup, timeout behavior, validation, quorum recovery, and three SDKs pass. “Dedicated” is scheduling isolation in this alpha; no throughput reservation or bandwidth SLO is claimed. |
| STREAM-013 | P1 | Open-format capture/export | M3 | Complete | G2, G7 | Manual and leader-driven automatic JSON Lines/JSON Array capture use SHA-256 artifacts, replicated schedule deadlines and next-offset checkpoints, stable maintenance identities, missed-deadline catch-up, bounded artifact rotation, pending-transaction barriers, snapshot/quorum recovery, and three SDKs. External cloud-object mirroring remains an integration gate. |
| STREAM-014 | P1 | Cross-cluster/region replication | M4 → M5 | Complete | G2, G3, G9 | A bounded contiguous ingress batch atomically persists source checkpoint, source-to-local mappings, loop path, and records. Exact retry, gap, local-loop, canonical snapshot, tablet command, HTTP, three SDK, and recovery tests pass. A deployment-specific transport worker and two-region RPO/RTO drill remain operational gates. |
| STREAM-015 | P1 | Logical superstream | M3 | Complete | G3, G4, G6 | Rust pins deterministic merge ordering; Go/Java/Python validate 1–128 unique named members, perform independently linearizable member reads, retain member identity, globally limit results, and sort by append time/member/partition/offset. The response explicitly denies an atomic cross-shard snapshot. |

## Work Queue

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| QUEUE-001 | P0 | Competing consumers and delivery transitions | M1 prototype → M2 | Slice | G0, G2, G4 | Typed real-runtime enqueue/acquire/Ack and committed rejection plus complete regional Go/Java/Python clients; the Python SDK settles competing deliveries after active-leader loss and all-voter reopen; pending: concurrent saturation/fairness corpus and native streaming receive |
| QUEUE-002 | P0 | Renewable visibility/acquisition lease | M1 prototype → M2 | Slice | G0, G2, G3, G4 | Exact renewed-token HTTP replay, consumer epoch, deadline, active-leader SIGKILL, old-term-token rejection, new-term redelivery, all-voter recovery, and regional SDK renewal/opaque-token APIs in three languages; pending: exhaustive partition/crash-point matrix |
| QUEUE-003 | P0 | Durability-aware publisher confirmation | M1 prototype → M2 | Slice | G0, G2, G3 | Standalone fsync evidence plus fixed-three-voter typed receipts only after majority persistence/local actor apply, minority semantics inherited from consensus gate; pending: authenticated placement-aware quorum matrix |
| QUEUE-004 | P0 | Delayed and scheduled messages | M1 prototype → M2 | Slice | G0, G2, G4 | Deterministic committed-order time normalization (including descending failover assignments), pure earliest-deadline selection across scheduled/TTL/max-age/dedupe/lease state, committed maintenance, and three-language maintenance/release APIs pass. The current regional leader now proposes due timers automatically; Python proves a delayed retry becomes ready without maintenance after Queue leader loss, converges, and reopens. Pending: precision/load/SLO report, indexed timer scale, and broader crash matrix |
| QUEUE-005 | P0 | Retry/backoff/jitter/attempt-age policy | M1 prototype → M2 | Slice | G0, G2, G4 | Deterministic non-zero jitter/terminal corpus plus typed release/Nack/maintain real-runtime flow, container visibility-timeout retry after failover, and full regional SDK dispositions; pending: broader policy and fault corpus |
| QUEUE-006 | P0 | Provenance-rich DLQ and redrive | M1 prototype → M2 | Slice | G2, G4, G5 | Typed Reject/redrive and immutable history APIs converge and survive all-node SIGKILL; regional v1 adds scoped linearizable history and exact-history redrive in Go/Java/Python, with Python executing it after Queue leader loss; pending: external immutable audit export and admin-only policy refinement |
| QUEUE-007 | P1 | TTL, queue expiry, capacity and overflow | M3 | Slice | G0, G2, G4 | Canonical metadata byte charging, exact count/3-MiB bounds, reject/drop/dead-letter overflow, non-lease eviction, TTL, durable idle expiry, snapshot validation, and dedupe-before-eviction boundaries pass deterministic tests. The rebuilt regional recovery/reopen campaign passes locally; protected release evidence is pending. |
| QUEUE-008 | P1 | FIFO sessions and renewable lock | M5 | Slice | G0, G2, G3, G4 | V3 session commands bind one exclusive lock to Queue incarnation, term, consumer epoch, generation, and deadline; FIFO selection, ordinary-consumer exclusion, renewal token rotation, stale fencing, snapshot recovery, three SDKs, and the rebuilt real failover/reopen scenario pass locally; protected evidence is pending. |
| QUEUE-009 | P1 | Dedupe identifier and window | M5 | Slice | G0, G2, G7 | The existing replicated `dedupe_id` window is preserved across compatible snapshots and now resolves before byte/count overflow without metadata replacement; deterministic, SDK, post-leader-loss, and full-reopen replay tests pass locally; protected release evidence is pending. |
| QUEUE-010 | P1 | Fair priority bands | M5 | Slice | G0, G2, G4 | Replicated effective priority ages by committed wait time, caps at 255, and ties by commit position/message ID; starvation and recovery determinism tests pass. Production fairness/load benchmarks remain an operational gate. |
| QUEUE-011 | P0 | Credit/prefetch and consumer concurrency | M1 native → M2 | Slice | G0, G4, G6 | Deterministic and real-three-runtime suites prove bounded request credit, per-consumer saturation across epochs, settlement replenishment, Queue-wide advanced concurrency, exact capacity evidence, pure flow observations, and Go/Java/Python APIs after leader loss. Batch acquisition is the current explicit prefetch mechanism; native streaming/automatic prefetch and backlog performance remain transport/scale gates. |
| QUEUE-012 | P1 | Dispatch shaping and circuit breaker | M5 | Slice | G4, G5, G8 | A replicated integer token bucket enforces rate/burst, Queue-wide live-delivery concurrency, consecutive-failure opening, committed-time cooldown, one half-open probe, Ack reset, and Nack/Reject failure recording. Deterministic tests pass; production downstream load/SLO evidence remains open. |
| QUEUE-013 | P2 | Deferred retrieval by identifier | M6 | Slice | G2, G4, G5 | V3 fenced defer and exact-ID receive exclude hidden work from ordinary acquisition, preserve reason/state through snapshots, reject session bypass, and are exposed/tested in Go/Java/Python. Exact retrieval after leader loss and all-voter reopen passes locally; protected recovery evidence is pending. |
| QUEUE-014 | P2 | Request/reply and temporary destinations | M6 | Slice | G0, G4, G6 | Bounded correlation/reply metadata is persisted and digested; linearizable commit-ordered correlation reads and all SDKs pass locally. A temporary destination is a managed Queue with durable idle expiry; no exactly-once RPC or cross-Queue transaction is claimed. |
| QUEUE-015 | P1 | At-least-once quorum DL forwarding | M5 | Slice | G2, G3, G7 | `quorum_durable` admission, durable source outbox, exact target-incarnation binding, stable source-history target identity, target-before-source-complete ordering, snapshot fencing, and the leader worker pass deterministic tests. The rebuilt Compose campaign observes one forwarded target record across source-leader loss, voter catch-up, and all-voter reopen; protected release evidence is pending. |

## Event Bus and Pub/Sub

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| BUS-001 | P0 | Topics, subscriptions, route/fan-out/wildcards | M1 basic → M2 | Slice | G0, G1, G4 | Deterministic lexical fan-out, Unicode wildcard truth table, bounded canonical route updates, atomic per-subscription outbox creation, majority-before-success, failover/catch-up, EPRS/all-node recovery, digest convergence, and authenticated regional routing in three SDKs pass locally. One Bus remains one logical shard; multi-shard routing and production backpressure evidence remain open. |
| BUS-002 | P0 | Attribute and JSON-content filters | M4 | Slice | G0, G4 | Conjunctive event/source/subject/header/JSON filtering and strict bounded path/map validation pass deterministic routing/recovery tests. A compiled/interpreted differential and fuzz corpus remains a compatibility gate. |
| BUS-003 | P0 | Pull, push, webhook, queue, stream targets | M4 | Slice | G0, G4, G5, G6 | Replicated pull acquisition supports bounded long poll; leader-owned executors cover signed webhook, API destination, endpoint pool, function, managed connector, and pinned Epoch Queue/Stream targets. Exact lease-before-I/O, stable idempotency, committed settlement, failover, and all-voter reopen pass locally and all three SDKs expose the lifecycle. Native bidirectional streaming transport and production backpressure/SLO evidence remain open. |
| BUS-004 | P0 | Per-target retry, timeout, rate, DLQ | M4 | Slice | G0, G2, G4, G5 | Per-subscription timeout/max-in-flight/retry, deterministic backoff/jitter, replicated integer rate/burst admission, automatic lease maintenance, terminal DLQ, bounded DLQ retention, exact redrive, and archive maintenance pass deterministic/tablet/SDK tests. Managed HTTP outcomes classify 2xx, 429/5xx, network, auth, and terminal failures. Broader crash/load/fairness and external audit evidence remain production gates. |
| BUS-005 | P0 | CloudEvents 1.0 over HTTP | M1 envelope → M4 | Slice | G0, G1, G6 | Signed and managed HTTP delivery emit CloudEvents 1.0 binary or structured JSON with stable ID/source/type/subject, content type, trace context, and side-effect idempotency. Real loopback OAuth/target and signed receiver tests pass. Official CloudEvents conformance, extension-registry, and non-JSON data matrices remain open. |
| BUS-006 | P1 | Archive and filtered replay | M4 | Slice | G2, G5, G7 | Inclusive time/filter replay, bounded browser-safe responses, count/age retention with leader-driven maintenance, checked capacity, atomic rejection, SDK reads, digest convergence, and EPRS/all-voter recovery pass locally. Production archive scale/object-tier and replay-campaign evidence remain open. |
| BUS-007 | P1 | Declarative input transformation | M4 | Slice | G0, G4, G7 | Bounded projection, rename, constants, templates, header addition, lookup enrichment, exact output/operation ceilings, and delivery-plan digest convergence pass deterministic and target-runtime tests. A broader differential/fuzz corpus remains open. |
| BUS-008 | P2 | Bounded synchronous enrichment | M6 | Slice | G5, G7, G8 | Replicated lookup definitions enforce deterministic no-network execution, required/missing behavior, and strict timeout/input/output/record bounds before routing. External enrichment calls are intentionally not implemented; scale/isolation evidence remains open. |
| BUS-009 | P1 | Schema validation integration | M4 | Complete | G5, G7 | Compiler-backed Avro, JSON Schema, and self-contained Protobuf definitions, monotonic immutable revisions, adjacent compatibility, exact references, producer/broker policies, bounded masked payload rejection, snapshot semantic revalidation, and regional recovery pass locally. External JSON references, Protobuf imports, and per-schema administration beyond namespace authorization are explicit non-claims. |
| BUS-010 | P1 | MQTT 5 state and QoS mapping | M4 | Slice | G0, G4, G6 | Persistent session/expiry, retained-message, wildcard, QoS-minimum, deterministic shared-subscription cursor, snapshot validation, and recovery semantics pass locally. An MQTT 5 wire gateway and named protocol conformance matrix remain open and are not claimed by this alpha. |
| BUS-011 | P0 | Signed webhooks and replay defense | M4 | Slice | G5, G6 | ADR-0030 defines leader ownership, exact lease-before-I/O ordering, HMAC-SHA-256 canonical input, external multi-key rotation, and at-least-once receiver duties. Rust and Go/Java/Python pin one shared vector; SDKs reject stale/noncanonical inputs and return `(delivery ID, attempt)`. PR #74, exact-main CI `32365193683`, and Pages `32365193694` cover public-only HTTPS, explicit loopback development, mixed/special-address rejection, DNS pinning, redirect/proxy suppression, invalid headers, bounded/redacted keys, 503 retry, 204 Ack, convergence, reopen, and published receiver guidance. Pending: receiver-owned durable replay-store reference, key hot reload/secret manager, network egress proxy, formal security review/fuzzing, and production penetration report |
| BUS-012 | P1 | Authenticated API destinations | M4 | Slice | G5, G7 | API destinations support API-key and OAuth2 client-credentials references through a strict bounded external secret store; function and connector resources may additionally use bearer references. OAuth retrieval/caching and target delivery share safe DNS-pinned, no-redirect/no-proxy egress and stable idempotency. External secret-manager integration, hot reload, private egress, and broader OAuth flows remain open. |
| BUS-013 | P2 | Global endpoint health/failover | M6 | Slice | G8, G9 | Replicated endpoint observations select deterministic healthy priority/region routes; actual egress failure commits unhealthy state before a later failover attempt. Local real-target tests pass. Active probing/automatic restoration and multi-region drills remain open. |
| BUS-014 | P2 | Owner/schema/lineage event catalog | M6 | Slice | G5, G7, G8 | Bounded replicated owner/schema/source/consumer/classification/sample metadata, revisions, deterministic search, snapshot validation, and integration-state reads pass locally. Dedicated catalog query UI/API authorization and lineage governance remain open. |
| BUS-015 | P1 | Function and managed-connector targets | M4 | Slice | G5, G7, G8 | Replicated function/connector revision and status, identities, allowlists, secret refs, partial record outcomes, replay intent, secret versions, crash-idempotent batch checkpoints, leader-owned target execution, and settlement ordering pass locally. Automatic external source polling, marketplace lifecycle, and production connector certification remain open. |

## Managed Platform

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| MGD-001 | P1 | Serverless and dedicated choices | M4 | Planned | G4, G5, G8, G10 | Pending: topology/semantic/isolation matrix |
| MGD-002 | P0 | Automatic placement and online rebalance | M1 prototype → M2 | Slice | G2, G3, G5 | The consensus-backed Rust Catalog allocates stable tablet/group identities and explicit three/five-voter placements across 3–1,024 physical nodes; each bounded supervisor materializes only assigned or transition-target groups. Go validates fresh mTLS-protected region/zone/rack/class/exclusion/capacity evidence, deterministically prioritizes policy repair, topology repair, then load improvement, and commits one lease-fenced learner-first target per resource. Policy-only reconciliation advances the managed desired/observed clock while retaining the explicit Rust Catalog/tablet clock; membership motion advances neither. Rust performs catch-up, joint consensus, Catalog finalization, removed-node shutdown, and durable reopen. Unit/full Go and Rust, rebuilt Compose, and one clean automatic-repair Kubernetes lifecycle pass locally. Pending: transactional multi-plan reservation, explicit hysteresis, split/merge, protected multi-control/Kubernetes evidence, and production chaos/SLO evidence. |
| MGD-003 | P1 | Policy-bound multidimensional autoscaling | M4 | Planned | G5, G8 | Pending: hysteresis/headroom load report |
| MGD-004 | P0 | Multi-zone replicas and failover | M1 prototype → M2 | Slice | G2, G3, G5 | Bounded evidence includes N-node physical capacity, independent three/five-voter profile placements, explicit zone/rack policy, exclusions and achieved-domain reporting, simultaneous Cache/Stream/Queue/Bus groups, EPRS persistence, leader replacement, truthful degradation, entry/snapshot catch-up, minority non-commit, all-voter `SIGKILL` replay, and a real four-node joint learner replacement with data continuity and reopen. Missing/ineligible voters and domain deficits now produce serialized automatic repair candidates. Pending: Kubernetes failure-domain attestation, public durability policy, broader fault matrix, protected live-cluster evidence, and failover SLO report. |
| MGD-005 | P1 | Geo DR, switch, promotion, failback | M4 → M5 | Planned | G3, G8, G9 | Pending: RPO/RTO and split-brain drill |
| MGD-006 | P1 | Backup, validation, semantic PITR | M3 | Slice | G2, G5, G7, G8 | The alpha-exit branch captures one versioned/bounded/checksummed Catalog-plus-tablet artifact from distributed leaders, restores all five profiles into fresh journals, wraps managed objects in AES-256-GCM, publishes atomically, authenticates retention candidates, schedules a non-overlapping operator CronJob, records exact status, and renders an immutable creation-time restore. Unit, seven-node, all-profile restore/reopen, tamper, fake-Kubernetes, and one clean live-Kubernetes backup/fresh-restore/digest/post-write campaign pass locally. Pending: log-based semantic PITR, external destinations/KMS, measured RPO/RTO, protected CI, and release publication. |
| MGD-007 | P1 | Guarded rolling upgrades | M5 | Slice | G3, G5, G6, G8, G10 | A data-node image change is now a restart-safe CR-status plan gated by a post-request encrypted backup, all-node mTLS inventory, stable three/five-voter membership, all-voter apply/replication evidence, term-fenced leader drain, explicit StatefulSet partition, exact-image readiness, and postflight verification before each lower ordinal. Failure stops and enters one-node-at-a-time stable-image rollback; strict receipts, stale epoch/term, lagging learner, transition ordering, and partition freeze pass locally. Pending: adjacent-version capability negotiation, real mixed-version Kubernetes upgrade/rollback under traffic, load/SLO stops, protected CI, and release evidence. |
| MGD-008 | P0 | Unified workload identity and authorization | M2 baseline → M4 | Slice | G0, G5, G6 | The shared strict v1 fingerprint policy and v2 identity policy authenticate Go HTTP/gRPC and Rust regional HTTP with explicit action plus four-part tenant scope. V2 verifies pinned OKP/Ed25519 OIDC tokens offline with exact issuer/audience/key, integer lifetime/skew, subject/token ID, bounded role mapping, and emergency SHA-256 token-ID revocation; duplicate JSON names and ambiguous/unknown inputs fail closed identically. Operator TLS Secrets and peer/control mTLS remain required, and the Go-to-Rust workload still uses its separate credential. Local schema/runtime parity, Go/Rust rejection matrices, HTTP boundaries, and credential-free audit-method evidence pass. Pending: protected beta.10 evidence, discovery/JWKS refresh, RS256/ES256, certificate issuance/revocation and mTLS subject-role mapping, hot replicated policy/ACLs, compatibility-protocol mapping, and the full authorization differential matrix. See [ADR-0048](adr/0048-oidc-and-durable-authorization-audit.md). |
| MGD-009 | P1 | Private ingress and controlled egress | M4 | Planned | G5, G8 | Pending: cloud connectivity/isolation report |
| MGD-010 | P0 | Transit/at-rest encryption and managed keys | M4 | Slice | G2, G5, G8 | Mandatory public TLS and peer/control mTLS are rendered for the operator deployment; Go/Java/Python/CLI support strict custom trust roots and client identities. Managed semantic backups use authenticated AES-256-GCM with mounted 32-byte keys and public key IDs. Pending: certificate issuance/rotation evidence, WAL/data-volume encryption, external KMS/customer-managed rotation drill, live handshake campaign, and security review. |
| MGD-011 | P0 | Immutable audit and history export | M1 basics → M4 | Slice | G2, G5, G8 | Go and Rust append bounded credential-free authentication/authorization decisions to separate owner-only canonical NDJSON journals. Decimal sequences, previous/record SHA-256 links, fsync-before-allow, full startup/export verification, sticky fail-closed behavior, one cross-language golden record, strict 1–1,000 record cursors, `audit.read`, and tenant-filtered Go/node exports pass local unit and HTTP tests. Compose and the operator persist each journal on its process data volume; the full regional campaign recomputes every digest and compares complete prefixes across control and all-node restart. This is tamper-evident local storage, not immutable WORM. Pending: protected beta.10 evidence, complete sensitive-operation taxonomy, policy/config/key/repair/replay history, retention/rotation, external acknowledged delivery, signed merged cross-node export, and delivery-failure reconciliation. See [ADR-0048](adr/0048-oidc-and-durable-authorization-audit.md). |
| MGD-012 | P0 | Telemetry, dashboards, alerts, OTel | M1 basics → M2 | Slice | G1, G5 | The current production-observability candidate adds bounded Prometheus request/stage/protocol/reconciliation metrics across Rust and Go; structured request/event/trace correlation; W3C extraction and propagation through HTTP, gRPC, regional calls, and compatibility translation; optional validated OTLP/HTTP export; internal-only node/control/gateway listeners; exact-tenant-authorized measured latency diagnosis; a console “Why slow?” view; operator/Compose discovery; and contract-tested Grafana, Prometheus alert, and Collector templates. Tenant labels are fingerprinted, capped, and overflowed without resource/key labels. Pending: exhaustive PRD 14.1 profile state gauges, telemetry retention policy, support-bundle automation, complete operational views, production load/fault/SLO evidence, and protected candidate CI. See [Observability](OBSERVABILITY.md) and [ADR-0045](adr/0045-bounded-observability-and-trace-propagation.md). |
| MGD-013 | P1 | Metering, budget, quotas, anomaly alerts | M4 → M5 | Planned | G5, G8 | Pending: raw-usage/billing reconciliation |
| MGD-014 | P0 | CLI, core SDKs, emulator, operator | M1 core → M2 | Slice | G1, G5, G10 | Go, Java, and Python regional SDKs cover all four native profiles and strict TLS configuration; the generated-contract Go CLI provides management lifecycle, diagnostics, and custom-CA/client identity; and the leader-elected Go operator reconciles N physical nodes, three/five-voter Catalog placement, durable control, Services/PVCs, mandatory trust material, scheduled encrypted backup, fresh-cluster restore, guarded partitioned data-node upgrades, hardened Jobs/pods, and observed current/target membership status. Beta.9 automatically executes serialized exclusion/topology/load repair through learner promotion/removal. The beta.10 candidate mounts node and control audit journals on their existing PVCs. Protected beta.9 CI/Pages/release evidence is green. Pending: beta.10 protected evidence, Kubernetes rack attestation, and a complete emulator command surface. |
| MGD-015 | P2 | Connector marketplace and lifecycle | M6 | Planned | G5, G7, G8, G10 | Pending: install/upgrade/provenance suite |
| MGD-016 | P1 | Customer-managed key rotation | M4 | Planned | G5, G8 | Pending: revoke/rotate/recover drill |
| MGD-017 | P1 | Terraform provider | M3 | Planned | G1, G5, G10 | Pending: plan/apply/import/drift suite |

## Control Plane

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| CTRL-001 | P0 | Idempotent declarative resource API | M1 → M2 | Slice | G0, G1, G3 | Generated RegionalAdmin Apply/Get/List/Delete, atomic 1–128-resource batches, exact affected-resource-authorized operation lookup, and resumable tenant-filtered watches use replicated Catalog outcomes. Operations preserve kind and caller delete-precondition presence independently of internal fencing; compacted capacity outcomes retain lookup authorization. Authority responses are bounded at 5 MiB. Exact replay, rebinding rejection, semantic failures, managed delete/recreate, maximum batches and real stale history pass the complete native three/five-controller matrix on main `d8adf75`. All seven Go/Java/Python management methods and their actual Catalog-fault matrix pass protected PR #152, merged at `3f18779`; all 516 downloaded receipts independently verify. Beta.12 passed [main verification](DELIVERY_CHECKLIST.md#release-checklist). Pending: public list pagination, advertised unknown-outcome/token-retention window, and soft delete/purge. See ADR-0050 and MANAGEMENT_SDK.md. |
| CTRL-002 | P0 | Strong versioned metadata and OCC | M1 prototype → M2 | Slice | G0, G2, G3 | Desired/status/tombstone/outcome state is consensus replicated; ReadIndex, a TTL/fence reconciler lease, atomic capacity/materialization and managed deletion reject stale owners and preserve exact native generations. Internal receipts are bounded; internal inventory is keyset-paged. Ordered legacy import preserves up to 4,096 generation records within byte limits. Snapshot v8/v9 compact capacity bindings preserve exact replay/conflict/lookup, allow only shrinking cleanup while sealed, and resume admission after headroom returns; v10 terminally fails closed when its reserved compact ledger fills. Three anti-affined control replicas, staged scale-up and two-instance PDB are rendered. The complete bounded native three/five-controller chaos gate passes main `d8adf75`; the three-language SDK matrix also passes protected PR #152 with all 516 receipts independently verified. Beta.12 passed [main verification](DELIVERY_CHECKLIST.md#release-checklist). Pending: horizontal Catalog capacity/sharding and seal migration, legacy token migration policy, and public operation retention. See ADR-0050. |
| CTRL-003 | P0 | Placement/residency/tenancy constraints | M2 | Slice | G0, G3, G5 | `ResourceSpec` supports allowed regions, minimum zones, minimum racks, required node class, and excluded node IDs; Go validates fresh authenticated topology before mutation, selects deterministic compliant voters, and publishes exact requested/achieved domain evidence. Policy changes can automatically repair ineligible assignments one voter at a time. Pending: dedicated tenancy, residency export enforcement, policy inheritance, Kubernetes/cloud topology attestation, and global transactional solving. |
| CTRL-004 | P0 | Safe topology and repair operations | M1 prototype → M2 | Slice | G2, G3, G5 | Term-fenced leader transfer plus a v5 Catalog-planned, durable, idempotent single-voter transition enforce add-learner, leader-observed catch-up, joint consensus, finalize, stop, and reopen ordering. Go now deterministically plans serialized policy repair, zone/rack repair, and load rebalance from fresh inventory; a replicated TTL/fence lease rejects stale controllers. Risk-specific reachability gates, stable plan tokens, current/bootstrap/target/committed/reachable status, and unchanged customer generations pass locally. The Kubernetes runner requests repair through managed exclusion. Pending: split/merge, transactional multi-plan reservation, protected evidence, and broader chaos. |
| CTRL-005 | P0 | Safe admission and limiting-resource reason | M2 | Slice | G3, G5, G8 | Rust reports maximum/used/available group slots; Go charges only additional shards and returns the stable limiting-node reason. Managed initial batches and learner transitions now carry a complete capacity observation into the lease-fenced Catalog command, which validates and reserves the whole transaction without partial mutation under concurrent controllers. Pending: multidimensional CPU/memory/disk/network sizing, fleet-wide multi-plan solving, protected saturation/chaos evidence, and hysteresis. |
| CTRL-006 | P1 | Change plan, approval, rollback | M4 | Planned | G3, G5, G8 | Pending: preview/apply/rollback audit suite |
| CTRL-007 | P1 | Versioned common resource templates | M3 | Planned | G0, G1, G5 | Pending: template golden manifests |
| CTRL-008 | P1 | Organization policy guardrails | M4 | Planned | G3, G5 | Pending: inherited-policy allow/deny matrix |

## Schemas, Transformations, and Connectors

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| INT-001 | P1 | Three schema formats and compatibility | M3 | Complete | G0, G7 | Official Avro parsing/reader-writer compatibility, JSON Schema meta-validation/payload compilation with conservative fail-closed compatibility, and self-contained proto2/proto3 descriptor compilation/canonical JSON validation pass malformed-definition, payload, adjacent-revision, root-message, snapshot, and recovery tests. External JSON references and Protobuf imports are deliberately unsupported. |
| INT-002 | P1 | Producer/broker validation modes | M3 | Complete | G5, G6, G7 | Disabled, producer, broker, and combined policies pass a mode-separation matrix. Go, Java, and Python expose typed registration/policy/removal plus linearizable explicit validation; publish commits deterministic broker rejection, and bounded errors do not reflect payload values. |
| INT-003 | P1 | Declarative field transforms | M4 | Planned | G0, G7 | Pending: transform golden/property suite |
| INT-004 | P2 | Resource-bounded transform sandbox | M6 | Planned | G5, G7 | Pending: escape/exhaustion security report |
| INT-005 | P1 | Source/target-aware connector checkpoints | M4 | Slice | G2, G7 | Managed targets commit checkpoint-before-source-settlement. HTTP opaque cursors, immutable object identity, PostgreSQL commit LSNs, MySQL binlog file/positions, and Kafka next offsets all pass through one record-before-checkpoint pipeline. Stable source/batch/index identities make crash-before-checkpoint replay duplicate-safe; PostgreSQL/Kafka acknowledge upstream only afterward. Real-process HTTP recovery and local pinned protocol conformance pass. Pending: broader crash-at-every-boundary and sustained failover histories. |
| INT-006 | P1 | Record errors, partial batch, replay/backfill | M4 | Slice | G4, G7 | Replicated connector state records per-record applied/error-routed outcomes, partial-result metadata, explicit replay intent, and bounded checkpoint history. HTTP rejects malformed/duplicate/oversized batches; immutable objects, raw CDC transactions, and Kafka records convert malformed/oversized input into stable error records without advancing past an incomplete database transaction. Pending: managed backfill orchestration, exhaustive mixed-result failover, and load certification. |
| INT-007 | P1 | Rotatable references and connector egress policy | M4 | Slice | G5, G7 | Source and target workers resolve bounded typed node-local secret references without replicating values. HTTP enforces allowlists, public-address DNS pinning, and no redirects/proxies; database/broker adapters default to verified TLS, restrict plaintext to explicit loopback development, require configured hosts in the allowlist, and close stateful sessions on lost eligibility. Pending: external secret-manager hot rotation, cloud workload identity, private managed egress identities, revocation drills, and an independent abuse report. |
| INT-008 | P1 | Initial storage, CDC, Kafka, HTTP connectors | M4 | Slice | G5, G6, G7, G8 | Leader-owned HTTP/CloudEvents, S3-compatible/Azure/GCS immutable-object, PostgreSQL logical-replication, MySQL row-binlog, and Kafka source adapters plus managed HTTP targets are implemented behind bounded source-reader contracts. Deterministic tests and a pinned SeaweedFS/PostgreSQL/MySQL/Kafka Compose matrix exercise ordering, cursors, credentials, real reads, post-checkpoint acknowledgement, and session release locally. Pending: live Azure/GCS cloud IAM, production load/soak/security certification, broad network crash injection, and protected release evidence. |
| INT-009 | P2 | Warehouse/search/analytics/bus connectors | M6 | Planned | G5, G7, G8 | Pending: marketplace conformance pack |

## Developer Experience

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| DX-001 | P0 | Official Go, Java, and Python SDKs | M1 one SDK → M2 | Slice | G0, G1, G4, G10 | Standalone tests and exact-source restart quickstarts remain green. All three share regional Stream, Queue, Event Bus and non-deferred Cache APIs: advanced state, atomic batch, independent multiplex, locks/TTL, changes, backup/PITR, query, lossy Pub/Sub, cold status, discovery/auth/fence/retry/read barriers; Stream adds keyed routing, batches, sessions and claim/fenced fetch. The Python recovery campaign executes all four profiles. All three additionally implement seven generated management methods; their complete actual Catalog-fault matrix, TLS/mTLS, manual ACK, original token/OCC and unknown-outcome contracts pass protected PR #152, merged at `3f18779`, with all 516 complete SDK receipts independently verified. Python response-shape validation and strict whole-package typing pass. Beta.12 passed [main verification](DELIVERY_CHECKLIST.md#release-checklist). Pending: generated native-profile response types, persistent native streaming/cooperative revoke, deferred package publication and the full contract/version matrix. |
| DX-002 | P0 | Generated guarantee-aware API docs | M1 → M2 | Slice | G0, G1, G10 | Hand-authored guarantee/error guidance, exact executable standalone quickstarts, and exact compilable regional Stream/Queue/Cache/Event Bus Go/Java/Python sources are built into the docs-only Pages artifact. Compatibility exposes its bounded Redis/Kafka/AMQP matrices and standard-client examples. The beta.10 candidate adds a dedicated identity/audit page with v2 policy, persistent startup, OIDC call, tenant-filtered export, tamper recovery, and exact non-claims; local format/lint/type/build passes and Pages asserts the markers. Pending: protected publication, generated API reference, and full doc lint. |
| DX-003 | P0 | Deterministic single-binary emulator | M1 → M2 | Slice | G1, G2, G4, G10 | Seeded scheduler, virtual clocks/fault plan/transport, golden EPTR history, fixed-voter consensus, real-process EPRS/SIGKILL, and typed Stream/Queue/Cache/Bus runtimes; pending: executable replay bundle and runnable emulator controls |
| DX-004 | P0 | Test containers and ephemeral namespaces | M1 → M2 | Slice | G1, G5, G10 | A unique three-node Compose project uses independent volumes, dynamic loopback ports, mounted policy, Go recovery, simultaneous four-profile failover/catch-up/all-node recovery, and post-failover Python lifecycles. The beta.10 campaign additionally recomputes every Go/Rust audit link and compares complete journal prefixes across control and all-node restart; it passes locally. The resumable alpha-exit and digest-pinned Kind campaigns retain typed evidence for mTLS install, all-profile traffic, backup, compacted-log voter replacement, guarded rollout, fresh restore, and post-restore writes. Pending: protected evidence for the updated audit campaign, elapsed 30-day operation, parallel campaigns, Go/Java live regional execution, and injected disk/network matrices. |
| DX-005 | P1 | Audited/redacted console message browser | M3 → M4 | Planned | G5, G7, G8 | Pending: access/redaction/action audit matrix |
| DX-006 | P0 | Explain live guarantees and cost drivers | M1 basic → M2 | Slice | G0, G3, G5 | The TypeScript console consumes only the Go BFF with an interactively entered session-only bearer, displays desired/observed/Catalog generations without rounding, placement risk, governance filters, and cost drivers. The same bearer slot now accepts externally issued v2 OIDC access tokens, and the beta.10 docs explain exact OIDC/audit guarantees and limits. Pending: protected beta.10 evidence, interactive browser OIDC/session exchange, achieved durability, usage/rate/currency inputs, accessibility evidence, and historical topology context. |
| DX-007 | P1 | Compatibility usage scanner | M3 | Slice | G0, G6 | `epoch-compat scan` accepts bounded auto/fixed-protocol newline manifests, preserves source lines, evaluates Kafka API versions and Redis option/database boundaries, emits the versioned `epoch.compatibility-scan/v1` text/JSON report, and fails CI at partial/unknown/unsupported thresholds. It recognizes Redis transaction/Pub/Sub, the partial Streams boundary, and non-transactional Kafka `InitProducerId` 0–5. The unsupported/unknown fixture corpus passes locally; live traffic capture and protected evidence remain open. |
| DX-008 | P1 | End-to-end event trace | M4 | Planned | G1, G4, G5, G7 | Pending: trace/history reconciliation |
| DX-009 | P1 | TypeScript, Rust, .NET SDKs | M3 | Planned | G0, G1, G6, G10 | Pending: multi-language client matrix |

## Lifecycle and Governance

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| GOV-001 | P1 | Recoverable delete and explicit purge | M4 | Planned | G2, G5, G7, G8 | Pending: recovery/purge completeness drill |
| GOV-002 | P2 | Legal hold and retention lock | M6 | Planned | G2, G5, G7 | Pending: non-bypass and audit review |
| GOV-003 | P1 | Payload/field redaction hooks | M4 | Planned | G5, G8 | Pending: restricted-data leakage corpus |
| GOV-004 | P1 | Residency policy and region allowlist | M4 | Planned | G3, G5, G9 | Pending: placement/export enforcement suite |
| GOV-005 | P0 | Ownership, cost, classification, tags | M2 | Complete | G1, G3, G5 | New managed resources require canonical owner/cost center/classification/tags; Go durable state, Protobuf/HTTP, Rust catalog command/snapshot v3, exact AND filters, authorized deterministic cost-driver aggregation, console controls, legacy recovery, and the real control/data-plane restart campaign are covered by ADR-0033 and the resource-governance guide. ABAC, metering, rates, and billing are separate requirements |
| GOV-006 | P0 | Exportable sensitive-action audit trail | M1 basics → M4 | Slice | G2, G5, G8 | The beta.10 candidate provides integrity-verified, tenant-filtered pages of Go control and per-node authentication/authorization history with separate `audit.read` policy, credential-free records, decimal cursors, and fail-closed durable storage. Pending: the complete sensitive-action/event matrix, policy/config/key/change-plan events, retention/rotation, external WORM delivery acknowledgement, redaction review, and reconciled signed cross-node exports. |

## Packaging and Runtime

| ID | Pri | Capability shorthand | Milestone | Status | Dependency gates | Verification evidence placeholder |
|---|---:|---|---|---|---|---|
| PKG-001 | P0 | Selective four-profile Rust node | M1 scaffold → M4 complete | Slice | G1, G4, G10 | One binary retains all four standalone profiles, supports the earlier mutually exclusive single-group modes, and now runs Catalog plus simultaneous Cache, Stream, Queue, and Event Bus groups through one bounded regional supervisor. Transition-target nodes materialize as learners and removed nodes stop after Catalog finalization. Pending: production role/profile selection, resource budgets, complete feature/config startup matrix, and protected/live replacement evidence. |
| PKG-002 | P0 | Shared engine/format standalone and cluster | M1 → M2 | Slice | G1, G2, G3, G10 | Checksummed segmented standalone format plus canonical typed Stream, Queue, Cache, and Event Bus commands applied from EPRS without a second clustered WAL; pending: supported standalone-to-cluster format/migration equivalence |
| PKG-003 | P0 | Standalone without hosted Go services | M1 | Slice | G1, G2, G10 | Rust node restart/recovery test; pending: extended disconnected lifecycle suite |
| PKG-004 | P0 | Three-node quorum/failover/placement | M1 prototype → M2 | Slice | G2, G3, G10 | Deterministic, real-process, and three-container evidence covers a dedicated Catalog, authenticated zone/rack topology, live group capacity, independently replicated shards and profiles, generation/epoch fencing, majority commit, leader loss, Go-observed degradation, entry/snapshot catch-up, minority non-commit, same-volume all-node recovery, and N-node three/five-voter selection. The four-node campaign adds automatic managed-policy repair, learner catch-up including refreshed snapshots after compaction, joint consensus, data continuity, removed-host shutdown, and reopen on the new voter set. Pending: stable non-experimental Rust administration API, exhaustive faults, protected Kubernetes automatic-repair evidence, and a published SLO report. |
| PKG-005 | P0 | OCI, Kubernetes dev, signed binaries | M1 dev → M2 | Slice | G1, G5, G10 | Five digest-base-pinned, exact-version, non-root node/control/operator/CLI/compatibility Dockerfiles build and pass strict local inspection. PR CI builds without publishing and generates structurally validated SPDX JSON evidence. The exact-main tag workflow builds Linux amd64/arm64 concurrently on matching native runners, transfers only immutable digests, assembles exact tags in a bounded finalize stage, attaches manifest provenance plus per-platform SBOM attestations, keylessly signs/verifies each manifest, and retains ten release SBOMs. ADR-0041 and the release-artifact guide freeze consumer verification. Pending: protected/tag execution, clean digest-pull Kubernetes evidence, raw signed binary archives, and wider install/vulnerability/reproducibility matrices. |
| PKG-006 | P1 | Rust embedded engine with guarantee ceiling | M2 experimental → M3 | Planned | G0, G1, G2, G10 | Pending: lifecycle/persistence contract suite |
| PKG-007 | P1 | Supervised sidecar/child for other languages | M2 → M3 | Planned | G1, G5, G10 | Pending: crash/isolation/upgrade matrix |
| PKG-008 | P1 | Deterministic parent lifecycle controls | M2 → M3 | Planned | G1, G2, G10 | Pending: process state-machine suite |
| PKG-009 | P0 | Truthful deployment mode in health/config | M1 | Slice | G0, G1, G3 | Pending: health/guarantee conformance suite |
| PKG-010 | P1 | No-reencoding standalone-to-cluster migration | M3 | Planned | G2, G3, G10 | Pending: golden dataset migration/rollback |
| PKG-011 | P1 | Signed Debian/RPM packages | M3 | Planned | G5, G10 | Pending: OS install/upgrade/service matrix |

## Coverage check

| Priority | Count |
|---|---:|
| P0 | 51 |
| P1 | 54 |
| P2 | 14 |
| Explicitly deferred catalog item | 1 |
| **Total** | **120** |

The catalog count excludes the three transaction classes separately deferred in PRD §8.5: arbitrary global transactions, transactions against unknown external APIs, and unbounded cross-profile transactions. Those are tracked as delivery constraints in [DELIVERY_PLAN.md](./DELIVERY_PLAN.md).
