# Development

This guide describes the reproducible local environment and the commands used
to build Epoch. Rust, Go, Java, Python, and TypeScript components have executable
checks; Docker-backed integration campaigns additionally require a live daemon.

Behavioral work follows the mandatory TDD, SOLID, and clean-code policy in
[ENGINEERING_STANDARDS.md](ENGINEERING_STANDARDS.md).

## Supported local baseline

The first development environment is macOS 26 on Apple Silicon. Linux is the
primary CI and container target. The current repository pins or validates:

| Tool | Version | Notes |
| --- | --- | --- |
| Go | 1.26.5 | Installed through Homebrew; also pinned by `go.mod` |
| Rust | 1.97.1 | Homebrew toolchain currently installed |
| Cargo | 1.97.1 | Installed with Rust |
| rustfmt | 1.9.0 | Required by `make format-check` |
| Clippy | 0.1.97 | Required by `make lint` |
| cargo-audit | 0.22.2 | Required by `make audit` and `make check` |
| protoc | 35.1 | Required for contract tooling and language generators |
| Buf | 1.72.0 | Lints and generates Protobuf contracts |
| Python | 3.11 or newer | Runs the official Python SDK and integration client |
| Java | 25 LTS or newer | Compiles Java 25 bytecode for the official Java SDK |
| Maven | 3.9.16 | Downloaded and checksum-pinned by `sdk/java/mvnw` |
| Ruff | 0.15.19 | Formats and lints `sdk/python` |
| actionlint | 1.7.12 | Validates GitHub Actions workflows and embedded shell |
| ShellCheck | 0.11.0 | Lints repository integration scripts |
| Node.js | 24 LTS | `.node-version` pins 24.18.0 |
| pnpm | 10.28.0 | Pinned by the root `package.json` |
| Docker | 29 or newer | Docker Desktop and Compose v2 |
| Kind | 0.32.0 | Required only by the disposable live Kubernetes release gate |
| kubectl | 1.34.0 | Required by offline manifests and the live Kubernetes release gate |
| GNU Make | 3.81 or newer | Root task interface; `just` is not required |

The project intentionally uses Node 24 LTS. The current machine also has Node
26 globally linked; do not unlink it if other projects need it. Put the
Homebrew Node 24 installation first only in the shell used for Epoch:

```shell
export PATH="/opt/homebrew/opt/node@24/bin:$PATH"
node --version
```

If `node@24` is missing or stale:

```shell
brew install node@24
brew upgrade node@24
```

## Install the native toolchain on macOS

Homebrew is the lowest-risk path for the current workstation:

```shell
brew install go rust protobuf buf pkgconf openssl@3 openjdk@25 node@24 pnpm actionlint shellcheck kind kubectl
python3 -m pip install ruff==0.15.19 mypy==2.1.0
```

The SDK contract candidate additionally requires its pinned Python generation
and typing extras for repository development. Keep these in a project virtual
environment; ordinary HTTP SDK consumers still need no runtime dependencies:

```shell
python3 -m venv .venv
. .venv/bin/activate
python -m pip install 'sdk/python[management,management-dev]' ruff==0.15.19 mypy==2.1.0
mkdir -p .cache
make install-go-protobuf-tools
python3 scripts/generate-java-management.py --install-plugin "$PWD/.cache/grpc-java-1.84.0"
```

Python management uses `grpcio` and `grpcio-tools` 1.86.1 with the Protobuf
7.37.1 runtime. `grpc-stubs` 1.53.0.6 and `types-protobuf` 7.37.0.20261223
support strict typing. When upgrading, update both extras in
`sdk/python/pyproject.toml` and the matching pins in
`scripts/generate-python-management.py`. Reinstall the extras, run
`python scripts/generate-python-management.py`, then verify with `--check`.
The bundled protoc determines the version in generated message headers.
`make generate` generates Go, Java, and Python, and
`make generate-check` rejects stale bindings in all three languages. Java uses
Buf 1.72.0, local Protobuf 35.1 / gRPC 1.84.0 compilers, and matching
runtime libraries. The installer supports Linux x86-64/arm64 and macOS
x86-64/arm64, checks the Maven Central artifact's pinned SHA-256 before
installation, and refuses existing destinations. Every Java generation
rechecks that checksum and the exact `protoc` version before invoking either
compiler; `--check` never installs tools or changes generated sources. Set
`EPOCH_GRPC_JAVA_PLUGIN` to an explicitly installed compiler's absolute path
if using a different directory. This uses Buf's [local plugin support](https://buf.build/docs/configuration/v2/buf-gen-yaml/#type-of-plugin),
not remote generation or a cached copy of expected generated sources.

Go generation likewise uses local `protoc-gen-go` 1.36.11 and
`protoc-gen-go-grpc` 1.5.1 with Buf 1.72.0. The installer builds them with
Go 1.26.5, requires the pinned module and go.mod checksums with SumDB enabled,
and uses fresh staging-private source, build and temporary caches with CGO
disabled. Their Go compiler version, clean-build tag, compiled module metadata
and version banners are verified before reuse; inherited-cache tools fail closed.
Tools live under `.cache/go-protobuf-1.36.11-1.5.1-source-v1`, not the global Go bin
directory. Set `EPOCH_PROTOBUF_GO_TOOLS` to another explicitly installed absolute
tool directory if needed. Installed, verified tools work offline; generation
does not call Buf's remote plugin service or require its request quota.
`--check` generates into a temporary directory, compares every byte and the
complete inventory, and never rewrites stale sources or deletes foreign files.
All 61 Java generated files are byte-identical to the previous remote output.
Its generated directory is compiled but excluded from
application formatting/Checkstyle, not edited or suppressed by hand. Python
generation namespaces imports/module identities beneath `epoch_sdk._generated`
and fills bare constructor `Mapping` parameters without changing wire
descriptors. The public `epoch_sdk.management` client now adds all seven calls,
bounded failover/deadlines/cancellation, typed receipt checks, and acknowledged
watches. `mypy --strict` covers its application modules and displayed example.
Python CI also executes its seven calls against the Go TLS-1.3-only/mTLS fixture;
set `EPOCH_PYTHON_MANAGEMENT_PROBE=python` locally to enable that Go test. Python
gRPC relies on the controller's minimum-version policy, not a nonexistent
client-side selector. Java CI explicitly compiles and enables
`TestManagementJavaTLS13GeneratedWire` with `EPOCH_JAVA_MANAGEMENT_PROBE=java`
and `EPOCH_JAVA_MANAGEMENT_CLASSPATH`; it verifies TLS 1.3/mTLS and refusal of
a TLS-1.2-only server. Public-SDK Catalog evidence remains open.

Xcode and its command-line tools supply Clang and the linker:

```shell
xcode-select -p
clang --version
```

The checked-in `rust-toolchain.toml` records Rust 1.97.1 and the required
components. A direct Homebrew `cargo` does not interpret that file, so
`make bootstrap-check` also validates the active compiler explicitly.

`rustup` is optional. It is useful for contributors who need automatic
toolchain selection, Miri, nightly-only fuzzing, or cross-compilation targets.
Avoid unintentionally mixing Homebrew Rust and rustup proxies: if rustup is
installed, ensure the intended toolchain appears first on `PATH`, confirm it
with `command -v rustc`, and keep the version at 1.97.1 for normal builds.

Evidence signing requires OpenSSL 3's Ed25519 support. Make automatically
prefers an installed Apple Silicon Homebrew `openssl@3` keg; macOS's system
LibreSSL 3.3.6 cannot generate these keys. For direct fixture commands, use
`export PATH="/opt/homebrew/opt/openssl@3/bin:$PATH"` (or your Intel Homebrew
installation's equivalent). `make bootstrap-check` verifies this dependency.

Install the dependency auditor at the repository-pinned version:

```shell
cargo install cargo-audit --version 0.22.2 --locked
cargo audit --version
```

Make never installs this tool implicitly. `make audit` and `make check` fail
with an installation hint when the executable is missing or has another
version.

Linux CI obtains `protoc` from the upstream v35.1 release with a pinned SHA-256
for each supported runner architecture. The installer requires a new, absolute
destination and supports Linux x86_64 and aarch64 only:

```shell
protoc_destination="${TMPDIR:-/tmp}/epoch-protoc-35.1"
test ! -e "$protoc_destination"
./scripts/install-protoc.sh "$protoc_destination"
export PATH="$protoc_destination/bin:$PATH"
test "$(protoc --version)" = "libprotoc 35.1"
```

It rejects an existing destination, unsupported platform, missing extraction
tools, checksum mismatch, unexpected archive layout, or unexpected compiler
version. It never falls back to an ambient `protoc`. macOS developers continue
to use the Homebrew package validated by `make bootstrap-check`.

## Verify the environment

From the repository root:

```shell
make bootstrap-check
```

The check is deliberately strict for Go, Rust, Maven, Ruff, protoc, and Buf. It
also requires Java 25 and Python 3.11 or newer and rejects a non-LTS Node major.
Docker Desktop must be running for Compose and integration tests, although
compilation and unit tests do not require the daemon.

## Repository-level package managers

Epoch deliberately keeps the native build systems:

- Cargo owns the Rust workspace and committed `Cargo.lock`.
- One Go module initially owns `control`, `operator`, generated bindings, and
  the typed native HTTP client under `sdk/go`.
- The checksum-pinned Maven wrapper owns the Java 25 client under `sdk/java`.
- Python packaging metadata owns the typed client under `sdk/python`.
- pnpm owns `console`, `sdk/typescript`, and browser tooling.
- Buf owns Protobuf linting, breaking-change policy, and generation.
- Make provides memorable root commands without hiding the native commands.

The Go module path `epoch.local/epoch` is explicitly provisional. It prevents
accidental publication under an uncleared organization name. Replace it in one
reviewed migration after the company, repository, domain, and package namespace
are selected; do not publish it as a stable import path.

## Dependency update policy

Dependabot staggers the six package ecosystems across the week and normally
opens at most one grouped routine version-update pull request per ecosystem
after a seven-day cooldown. Routine Go, Java, Python, npm, and GitHub Actions
updates are limited to SemVer minor and patch releases. Routine Cargo updates
are patch-only because a `0.x` minor change can be API-breaking and the
consensus dependency graph is deliberately pinned. Security updates use a
separate group and are never filtered or delayed by the routine-version policy.

Go reserves two pull-request slots. Kubernetes packages (`k8s.io/*` and
`sigs.k8s.io/*`) are grouped into a dedicated release-line change because a
`0.x` minor bump can remove APIs and requires a coordinated operator migration.
The ordinary Go group excludes those packages, so a red Kubernetes migration
cannot block unrelated routine updates. The separate security group remains
unfiltered.

The Maven entry covers both `sdk/java` and `tests/compatibility/java` in the
same group, including the Kafka and RabbitMQ conformance clients. The root npm
entry covers the pnpm workspace. `make test-dependabot` verifies manifest
coverage, grouped routine limits, and the unrestricted security-update policy
locally and in CI, using the workspace's existing YAML parser. These are
repository policy contracts, not a replacement for GitHub's
[Dependabot configuration validation](https://docs.github.com/en/code-security/reference/supply-chain-security/dependabot-options-reference).

Protocol-client upgrades must update the regional campaign's reported client
versions, the fixture's completion banner, and the current compatibility guide
and docs page, then rerun fixture and real-regional conformance. A Python contract
checks the campaign's Java client versions against the Maven manifest, preventing
a bot update from silently relabeling new-client evidence as an older release.
Historical release notes remain unchanged. Docker image digests and toolchains
pinned in scripts are still maintained explicitly; this configuration does not
claim to update every test tool or container automatically.

Major migrations, Cargo `0.x` minor migrations, runtime-floor changes, and
coupled toolchain upgrades are maintained on explicit branches. They require a
compatibility note and the same language, integration, container, and
documentation gates as product code. Dependabot pull requests are not
auto-merged; a green check on one dependency does not prove that a collection
of independently generated updates is compatible.

When a maintainer folds bot updates into an active feature PR, preserve the
manifest/lockfile changes, identify the superseded PRs in its description, and
verify the combined graph. Close superseded bot PRs only after those updates
land on `main`. Security fixes should not wait for an unrelated feature release.

The current Zstandard migration includes transitive Kafka and MySQL binlog
dependencies. Its immutable upstream pin, narrowly patched MySQL source,
offline integrity contracts, and removal conditions are documented in
[DEPENDENCY_SECURITY.md](DEPENDENCY_SECURITY.md). `make test-dependency-security`
runs locally, in the unit/audit gates, and in CI; source provenance is also
checked before Rust and Docker compilation. Do not edit vendored source to fix
an application build or suppress its integrity checks.

## Common commands

```shell
make help             # list commands
make format           # update source formatting
make format-check     # verify formatting without writes
make generate         # regenerate Go Protobuf bindings
make lint             # Rust, Go, Java, Python, TypeScript, and Protobuf checks
make audit            # pinned Rust and npm dependency advisory gates
make test             # local unit tests
make test-integration # real processes plus exact published SDK quickstarts
make build            # compile all current components
make check            # normal pre-commit gate
make ci               # local deterministic CI gate
make kubernetes-config # render and strictly type-check the operator Kustomize tree offline
make test-kubernetes-runner # unit-test live-campaign contracts without Docker
make test-kubernetes-live # exact-source disposable four-node managed lifecycle
make test-observability-assets # validate collector, dashboard, alerts, and metric policy
make test-ci-optimization # verify cache isolation, independent jobs, and unchanged runtime coverage
```

`make check` includes `make audit`; it therefore requires the pinned
`cargo-audit` installation above and a frozen pnpm installation. The Make
targets remain thin wrappers. When debugging a failure, rerun the native command
printed by Make rather than adding behavior that exists only in the wrapper.

The live Kubernetes target is intentionally separate from `make check` because
it builds three images and creates five Kind containers. Final alpha-exit/beta
evidence must run it on the frozen candidate; `--skip-build` is diagnostic only.
See [Live Kubernetes alpha-exit campaign](KUBERNETES_ALPHA_EXIT.md).

## Protobuf contracts

Place versioned contracts under:

```text
spec/proto/epoch/<surface>/v1/*.proto
```

Public data APIs, Rust regional administration APIs, and internal Go fleet APIs
must use separate packages even when they share common messages. Wire packages
are versioned from their first commit. Never expose Rust or Go implementation
types as a persisted or network contract.

The initial `buf.gen.yaml` generates Go message and gRPC bindings into
`sdk/go/gen` with pinned remote plugins. Generation therefore requires network
access to the Buf Schema Registry. Rust bindings remain owned by the Rust
workspace build/`xtask` path so tonic/prost versions stay aligned with Cargo.

Run:

```shell
make generate
buf lint
```

Generated output is reviewed and committed. Do not edit it manually. CI runs
generation and rejects a diff. Before a public API is released, CI must also run
Buf's breaking check against the default branch or a published registry label.

Managed regional resource fixtures must include the governance object described
in [Resource Governance](RESOURCE_GOVERNANCE.md). Direct local/legacy fixtures
may omit it only when the test explicitly covers backward-compatible recovery.

## OCI artifact development

Pull requests build the node, control, operator, CLI, and compatibility gateway
Dockerfiles but never publish them. Each image must include synchronized version
and exact Git revision labels, run as an explicit non-root user, expose the
expected entrypoint, and contain no credential-shaped default environment
value.

Build and inspect the five candidates with the commands in
[Release artifacts](RELEASE_ARTIFACTS.md). CI uses the pinned Anchore SBOM
action; a local standalone Syft may generate equivalent SPDX JSON evidence. Do
not commit generated SBOMs, image archives, credentials, or runtime volumes.
Only the exact-main tag workflow can authenticate to GHCR. All workflow actions
are pinned by full commit SHA, and a version comment records the reviewed tag.
See [ADR-0041](adr/0041-tag-only-oci-supply-chain.md).

## CI performance and trust boundaries

Rust quality, standalone/docs integration, connector conformance, and protocol
conformance start independently. Each job installs its own tools and still
builds and tests the checked-out source; none consumes an earlier job's test
result as a substitute. The protected Rust and integration checks remain
required independently.

Cargo dependency caches are isolated by operating system, architecture, hosted
runner image, pinned Rust version, and lockfile. Compiler caches additionally
use job-specific namespaces, build/Protobuf configuration, and source revision.
A compatible fallback may warm compilation, but never skips Cargo validation,
tests, Clippy, or live probes. Incremental and documentation artifacts are not
retained in the compiler cache.

Native arm64 and the five amd64 OCI builds use the same pinned Buildx actions as
releases, with separate CI cache scopes per component and architecture. Builds
load locally and explicitly do not push. Cache export is bounded and optional;
build, exact-revision/non-root inspection, SBOM generation, and real runtime
proof remain mandatory. A cache is not evidence of a passing test.

Catalog management point reads and inventory pages use narrow owned views
rather than full diagnostic snapshots. A page captures its high-water cursor,
bounded records, and continuation flag under one state read lock, then applies
the unchanged HTTP byte bound. Existing strong-read routes retain their
ReadIndex barrier, health and authorization checks; diagnostic local-read
routes do not silently acquire a different consistency contract. Unit and
real-voter tests check wire parity, continuation after byte truncation, stale
local-state refusal, and zero full-snapshot reads on these paths. This reduces
unnecessary work; wall-time improvement still requires the unchanged live
three/five-controller campaign.

The three/five-controller matrix still requires both complete fleets and
independent receipt verification. Startup waits for a real strong Catalog read
through every live controller, not merely a healthy HTTP listener. Only this
read-only preflight retries; the initial concurrent writes retain their strict
first-response and replay assertions. Lease reads retain the existing consensus
ReadIndex barrier; the lease-only snapshot avoids copying unrelated inventory
and hashing retained change history.

The baseline SDK [CI run](https://github.com/Ripan-Roy/epoch/actions/runs/37380683463)
spent 53m16s in the successful five-controller proof step. About 38m09s advanced
the first real history floor, followed by about 5m57s expiring saved SDK
checkpoints. That run failed overall because the three-controller worker wrote
before Catalog election completed. These are baseline measurements, not a
claimed speedup: fresh exact-source CI must establish the optimized runtime.
No history size, fixture inventory, failure phase, checkpoint rule, lease TTL,
or recovery timeout is reduced to make CI faster.

Concurrent management writes can advance the inventory cursor while Go pages
through the Catalog. The registry discards that scan and allows at most three
fresh coherent scans, all under the same caller context and ten-second cap.
It never publishes partial counts or ignores malformed pages or cursor
regression. This production read recovery is separate from the read-only
campaign startup preflight; neither changes the strict mutation assertions.

## Runtime configuration and local ports

The initial standalone development contract is:

| Setting | Default |
| --- | --- |
| Deployment mode | `standalone` |
| Native gRPC address | `0.0.0.0:7600` |
| Native/admin HTTP address | `0.0.0.0:7601` |
| Internal metrics/diagnostics | `127.0.0.1:7602` |
| Data directory in the image | `/var/lib/epoch` |
| Browser origins | local Vite dev/preview on `127.0.0.1` and `localhost` |

The current managed-control alpha uses:

| Setting | Default |
| --- | --- |
| Go HTTP health/registry/browser BFF | `0.0.0.0:8080` |
| Go RegionalAdmin gRPC | `0.0.0.0:8081` |
| Go internal metrics | `127.0.0.1:9090` |
| Rust authority endpoints | `http://127.0.0.1:7601` |
| Reconcile interval | `1s` |
| Replicated management metadata | Rust Catalog consensus |
| Optional legacy bbolt import | `data/control/registry.db` |
| Console managed API | `http://127.0.0.1:8080` |

The first node exposes its implemented native and administrative HTTP routes on
7601. Port 7600 is reserved for the native gRPC service as contracts land.
Public health endpoints are `/healthz` and `/readyz`. The separate 7602
listener serves internal `/healthz`, `/metrics`, and measured latency
diagnostics. Control serves internal `/metrics` on 9090; `epoch-compat` uses
9100. Compose binds these ports to loopback and the Kubernetes operator exposes
only internal Services. Configure optional W3C trace export with
`EPOCH_OTLP_ENDPOINT`; enable Rust JSON output with `EPOCH_JSON_LOGS=true`. See
[Observability](OBSERVABILITY.md).

Browser access is restricted to a comma-delimited exact-origin allowlist. Set
`--allowed-origins` or `EPOCH_ALLOWED_ORIGINS` when serving the local console
from another HTTP(S) origin; paths, query strings, credentials, opaque origins,
and wildcards are invalid. Origins are canonicalized before matching. This
setting does not authenticate native clients and must not be used as a network
security boundary.

The Go BFF has an independent `EPOCH_CONTROL_ALLOWED_ORIGINS` exact-origin
allowlist. Configure its comma-delimited Rust authority set with
`EPOCH_CONTROL_REGIONAL_ENDPOINTS`, its HTTP/gRPC listeners with
`EPOCH_CONTROL_ADDR` and `EPOCH_CONTROL_GRPC_ADDR`, and its positive interval
with `EPOCH_CONTROL_RECONCILE_INTERVAL`. The deprecated
`EPOCH_CONTROL_STATE_PATH` name selects the former bbolt metadata file only
while upgrading; prefer the explicit
`EPOCH_CONTROL_LEGACY_STATE_PATH` name. Set a stable, unique
`EPOCH_CONTROL_INSTANCE_ID` for each Go replica. Desired resources, observed
status, request outcomes, generation tombstones, change cursors, and the active
reconciler lease commit in Rust Catalog consensus before acknowledgement. A
valid legacy database is imported idempotently and retained; corrupt or
unknown-version legacy state fails startup closed. The console uses
`VITE_EPOCH_CONTROL_BASE_URL` and never receives Rust node URLs for regional
placement. Node and control allowlists reject wildcards, paths, query strings,
credentials, and non-HTTP(S) origins.

Managed and regional beta processes also require one shared identity policy and
durable audit path:

- `EPOCH_AUTH_POLICY_PATH` points to either the strict fingerprint-only v1
  policy or the OIDC-capable v2 policy for both `epoch-control` and a regional
  `epoch-node`.
- `EPOCH_CONTROL_AUDIT_PATH` is the Go journal. `EPOCH_AUDIT_PATH` is the Rust
  journal and defaults to `<EPOCH_DATA_DIR>/audit.ndjson`. Put both on durable,
  single-writer storage with owner-only permissions.
- `EPOCH_CONTROL_REGIONAL_TOKEN` supplies the Go service's raw regional
  workload credential. Never print it, pass it on a command line, or commit a
  non-fixture value.
- HTTP uses `Authorization: Bearer ...`; RegionalAdmin gRPC uses the
  `authorization` metadata key. Health and CORS preflight remain public.
- The console obtains a token interactively and stores it only in
  `sessionStorage`. There is intentionally no `VITE_*` token setting because
  Vite values are compiled into the static bundle.

The v1 example policy and decision corpus under `spec/auth/` contain public
development tokens. They are safe only for disposable loopback/Compose tests.
The v2 example uses a public test Ed25519 key; replace its issuer, audiences,
keys, roles, and scopes. Offline OIDC verification, short token lifetimes,
bounded `jti` revocation, mTLS, and hash-linked local audit export are
implemented. Interactive login, JWKS refresh, hot/replicated policy, external
WORM audit delivery, and production secret injection remain open.

For a fresh data directory, the standalone node stores its active engine
journal in `$EPOCH_DATA_DIR/engine-wal/`. Files are named `segment-*.wal`; the
default development paths therefore begin at `.epoch/engine-wal/` locally and
`/var/lib/epoch/engine-wal/` in the development image. `engine.wal` is a
versioned activation marker and the cross-version writer lock. The segmented
directory also contains a writer lock, a durable WAL identity, and the manifest
that defines committed segment topology.

The active segment rotates before ordinary growth crosses the configured
threshold. The default is 64 MiB and can be changed with
`--wal-segment-bytes` or `EPOCH_WAL_SEGMENT_BYTES`; this is a rotation setting,
not retention, compaction, or a disk quota. Frames are never split, so one frame
larger than the threshold may occupy an otherwise empty segment. All segments
use checksummed v1 WAL frames and one global, contiguous sequence. The
checksummed `manifest.v1` records each segment's exact committed length, ending
sequence, and whole-file checksum. Startup rejects missing or unexpected files,
gaps, reordered segments, truncated committed data, invalid frames, foreign
metadata, and checksum corruption. It may discard only an uncommitted suffix
beyond the active segment's manifested length; extra bytes in a sealed segment
fail startup.

Streams and Queues configured as `local_durable` use this journal; volatile
resources are intentionally absent after restart. Queue commands include
enqueue, acquire, settlement, redrive, and time-driven maintenance so recovered
lease tokens and retry state remain deterministic.

`$EPOCH_DATA_DIR/engine.wal` was also the earlier single-file WAL location. A
pre-existing valid legacy WAL stays in that layout: the current node locks,
replays, repairs only an incomplete crash tail, and continues appending to the
same file. It does not create segmented history, so an offline downgrade remains
safe. Automatic conversion is intentionally deferred until Epoch has an
explicit migration and rollback protocol.

On a fresh installation, Epoch first writes a staging marker that an older
single-file-only binary cannot parse, creates and syncs the segmented journal,
then atomically installs the active marker. Do not modify either marker or mix a
legacy file with `engine-wal/`; ambiguous histories fail startup instead of
guessing. A second old or new process is rejected by the shared lock.

The standalone storage mode has no snapshots, compaction, retention deletion,
object tier, replication, or replica repair. Losing the host and its storage
can still lose all locally durable data.

## Containers

Validate Compose without starting a daemon workload:

```shell
make compose-config
```

Start the standalone node:

```shell
make compose-up
docker compose -f deploy/compose/docker-compose.yml logs --follow epoch-node
```

Stop it while retaining the named data volume:

```shell
make compose-down
```

Validate or run the opt-in fixed-three-voter consensus probe:

```shell
make compose-probe-config
make compose-probe-up
make compose-probe-down
```

Its three public profile endpoints are still standalone. By default, the
separate local diagnostic listeners replicate opaque probe bytes; see
[Experimental Consensus Probe](CONSENSUS_PROBE.md). Setting
`EPOCH_EXPERIMENTAL_STREAM_TABLET_ENABLED=true` replaces those opaque proposal
routes with the bounded typed Stream milestone described in
[Experimental Stream Tablet](STREAM_TABLET.md), including compressed atomic
batches plus generation-fenced consumer-group commit/reset/lag/replay routes.
`EPOCH_EXPERIMENTAL_QUEUE_TABLET_ENABLED=true` instead mounts the typed Queue
mutation/status/history routes described in
[Experimental Replicated Queue Tablet](QUEUE_TABLET.md).
`EPOCH_EXPERIMENTAL_CACHE_TABLET_ENABLED=true` selects the single-shard Cache
mutation/status/observation routes described in
[Experimental Replicated Cache Tablet](CACHE_TABLET.md).
`EPOCH_EXPERIMENTAL_BUS_TABLET_ENABLED=true` selects the Event Bus
ingress/outbox mutation, status, archive-replay, and delivery-query routes
described in
[Experimental Replicated Event Bus Tablet](BUS_TABLET.md). Stream, Queue,
Cache, Bus, and opaque proposal modes are mutually exclusive for one group, and
none changes the public API or SDK guarantee ceiling. Run
`make test-stream-tablet`, `make test-queue-tablet`, `make test-cache-tablet`,
or `make test-bus-tablet` for the disposable three-container proofs.

The diagnostic listener also supports explicit local consensus checkpoint
creation at `POST /experimental/v1/consensus/checkpoints`; status reports
`checkpoint_index` and `retained_log_first_index`. See
[Consensus Checkpoints and Snapshot Catch-up](CONSENSUS_CHECKPOINTS.md). The
checkpoint is bounded and fsynced before logical Raft-prefix compaction. It is
not a profile backup or PITR artifact. EPSN v2 checkpoints atomically reclaim
obsolete EPRS generations. The regional runtime schedules the same operation
for catalog and all materialized profile groups on every healthy voter with
`EPOCH_REGIONAL_CHECKPOINT_INTERVAL_MS` and
`EPOCH_REGIONAL_CHECKPOINT_MIN_APPLIED_ENTRIES`; see
[ADR-0028](adr/0028-automatic-regional-consensus-checkpoints.md).

Validate or run the regional multi-tablet topology:

```shell
make compose-regional-config
make compose-regional-up
EPOCH_CONTROL_REGIONAL_ENDPOINTS=http://127.0.0.1:18661,http://127.0.0.1:18662,http://127.0.0.1:18663 \
EPOCH_CONTROL_INSTANCE_ID=local-control-0 \
EPOCH_CONTROL_LEGACY_STATE_PATH=.epoch/control/registry.db \
EPOCH_CONTROL_AUDIT_PATH=.epoch/control/audit.ndjson \
EPOCH_AUTH_POLICY_PATH=spec/auth/bootstrap-policy-v1.example.json \
EPOCH_CONTROL_REGIONAL_TOKEN=epoch-dev-control-v1 \
  go run ./control/cmd/epoch-control
VITE_EPOCH_CONTROL_BASE_URL=http://127.0.0.1:8080 \
  pnpm --filter @epoch/console dev
make compose-regional-down
```

The Compose model enables `EPOCH_REGIONAL_RUNTIME_ENABLED`, reserves consensus
group 1 for the catalog, shares one peer listener per node, caps the process at
16 groups, configures three `ap-south` zones and racks, and mounts one
independent volume per voter. `EPOCH_REGIONAL_REGION`, `EPOCH_REGIONAL_ZONE`,
`EPOCH_REGIONAL_RACK`, and `EPOCH_REGIONAL_NODE_CLASS` configure bounded
node-local placement identity.
The default Go process
connects to only `127.0.0.1:7601`; the example overrides it with all three
published Compose node URLs. The console points only at the Go HTTP address;
enter `epoch-dev-admin-v1` in its managed-control credential panel.

Signed HTTP/webhook execution is opt-in. Supply the same strict external key
file to every regional node:

```json
{"format_version":1,"keys":[{"id":"primary","secret":"replace-with-at-least-32-byte-secret"}]}
```

Set `EPOCH_REGIONAL_WEBHOOK_SIGNING_KEYS_PATH` to that file and optionally
`EPOCH_REGIONAL_WEBHOOK_DELIVERY_INTERVAL_MS` (default 100 ms). Production
targets require public HTTPS. A local process test may additionally set
`EPOCH_REGIONAL_WEBHOOK_ALLOW_HTTP_LOOPBACK=true`; never use that switch as a
private-network egress policy. The key ID, not the secret, is captured in the
subscription/outbox. See
[ADR-0030](adr/0030-leader-owned-signed-webhook-delivery.md).

Epoch Queue and Stream target execution is always enabled in regional mode.
Optionally set `EPOCH_REGIONAL_EPOCH_TARGET_DELIVERY_INTERVAL_MS` (default 100
ms; range 1–60,000) on every node. The source Bus leader resolves targets in
the same catalog scope, pins the destination generation/tablet coordinates,
and forwards to the destination group's known leader. No signing-key or
application dispatcher is required. See
[ADR-0031](adr/0031-leader-owned-epoch-target-delivery.md).

Run `make test-regional-runtime` for the disposable end-to-end campaign. It
allocates its own ports/project/volumes, builds the Go control binary, verifies
authorization-protected topology/group capacity, creates a three-zone managed resource
through Go, proves an over-capacity request does not mutate Rust, verifies the
browser BFF, kills and reopens the Go process against the same metadata file,
proves exact request replay, exercises all four typed profiles, kills the
managed Stream leader, and runs the real Python regional client through
append/exact retry/linearizable fetch/checkpoint/lag, two-member session
assignment, heartbeat, inclusive expiry, and rebalance before catching up that
voter. It then kills the Queue leader and runs the Python Queue client through
enqueue/exact retry, credit acquisition, lease extension, settlement,
dead-letter inspection, redrive, and final acknowledgement. Finally it kills
the Cache leader and runs typed values, exact retry, CAS, committed LRU access,
increment, an atomic batch, deterministic capacity eviction, fenced lock
renewal/guarded delete, and explicit expiry through the Python Cache client. It
then kills the Event Bus leader and runs exact publish,
archive, delivery failure/retry/settlement, query, subscription removal, and
status through the Python Event Bus client. Finally it kills every Rust node,
reopens the same volumes, and removes only its scoped
resources. The displayed Go, Java, and Python regional sources are compiled by
`tests/integration/docs-quickstarts.sh`; see
[Regional Stream SDK](REGIONAL_STREAM_SDK.md) and
[Regional Queue SDK](REGIONAL_QUEUE_SDK.md), and
[Regional Cache SDK](REGIONAL_CACHE_SDK.md), and
[Regional Event Bus SDK](REGIONAL_EVENT_BUS_SDK.md). `epoch-catalog` remains
independently testable with `cargo test -p epoch-catalog --all-targets`.

The real-process signed and Epoch-target delivery/retry/reopen proof is:

```shell
cargo test -p epoch-node --test regional_process \
  regional_processes_fail_over_reopen_and_converge -- --nocapture
```

It binds loopback ports and launches three local `epoch-node` children, so the
test needs permission to create local listeners. The same test provisions
Queue and three-shard Stream destinations, publishes a keyed Bus event, waits
for both target commits and source acknowledgements, then proves one target
record remains after all-voter reopen. Explicit three/five-voter membership,
rack-aware selection, and serialized automatic repair/rebalance are now
implemented separately. Transactional multi-resource planning, production peer
identity/TLS, user-exportable backups/PITR, follower read routing, and
transactional assignment-plus-offset handoff, background session maintenance,
and cooperative revoke remain subsequent slices. Internal native voter
checkpoints and physical EPRS reclamation are documented in
[ADR-0022](adr/0022-profile-native-checkpoints-and-physical-reclamation.md),
and automatic local scheduling is documented in
[ADR-0028](adr/0028-automatic-regional-consensus-checkpoints.md). See
[ADR-0009](adr/0009-regional-tablet-catalog.md) and
[ADR-0010](adr/0010-durable-managed-metadata.md), the bootstrap security
boundary in [ADR-0011](adr/0011-bootstrap-authz-audit-baseline.md), and
topology admission in [ADR-0012](adr/0012-topology-aware-admission.md), and
automatic placement planning in
[ADR-0047](adr/0047-automatic-topology-repair-and-rebalance.md).
Regional route/SDK behavior is frozen in
[ADR-0017](adr/0017-regional-stream-v1-and-sdk-routing.md) and
[ADR-0018](adr/0018-regional-queue-v1-and-sdk-routing.md), and
[ADR-0019](adr/0019-regional-cache-v1-and-sdk-routing.md), and
[ADR-0020](adr/0020-regional-event-bus-v1-and-sdk-routing.md).
Consumer-session behavior is frozen in
[ADR-0025](adr/0025-stream-consumer-sessions.md).

To discard local data, explicitly add `--volumes` to the Compose down command.
That is destructive and is intentionally not part of the Make target.

## Code boundaries

- `epoch-core` remains I/O-free and must not acquire Tokio, protocol, storage,
  or cloud dependencies.
- Gateways authenticate, authorize, validate, normalize, and route. They own no
  durable state.
- Profile engines use narrow storage and consensus interfaces and do not call
  one another. Pipes are explicit cross-profile resources.
- Volatile cache operations do not append to the durable log unless the resource
  selects durability or change capture.
- Go reconciles desired state through versioned Rust administration APIs. It
  never opens a node data file.
- Time-dependent logic receives an injected monotonic/deterministic clock.
- Runtime configuration selects enabled roles and profiles. Official semantics
  must not depend on undocumented Cargo feature combinations.

The workspace forbids unsafe Rust. A future low-level exception requires an ADR
with stated invariants, a narrowly scoped crate, fuzz/property coverage, Miri
where applicable, and security review.

## Local data and secrets

Runtime state belongs under `.epoch`, `data`, or a configured external path;
these root directories are ignored by Git. Do not put data under a source crate.
Never commit `.env`, private keys, certificates, webhook secrets, connector
credentials, payload dumps, or production traces. Examples use `.env.example`
with non-secret values.

## Troubleshooting

### The wrong Rust compiler is active

```shell
command -v rustc
rustc --version
command -v cargo
cargo --version
```

Both commands must resolve to the same Homebrew or rustup toolchain and report
1.97.1.

### `make bootstrap-check` reports Node 26

Prepend Homebrew Node 24 for the current shell:

```shell
export PATH="/opt/homebrew/opt/node@24/bin:$PATH"
hash -r
make bootstrap-check
```

If the keg-only Node 24 binary fails to load a Homebrew library (for example,
an older `libsimdjson` soname), refresh that keg before changing `PATH`:

```shell
brew upgrade node@24
```

If Homebrew reports it current but the dynamic-link error remains, use
`brew reinstall node@24`. This repairs the keg against current Homebrew
dependencies; do not work around it with a hand-made library symlink.

### Docker cannot access its socket

Start Docker Desktop and verify the selected context:

```shell
docker context show
docker info
```

Do not change socket permissions broadly. Fix the Desktop/context state.

### Buf cannot generate

Confirm Buf 1.72.0 and the contracts under `spec/proto`. All three language
generators run locally. Install the source-verified Go plugins with
`make install-go-protobuf-tools`; first installation requires the public Go
proxy and SumDB, while subsequent verified generation uses no remote plugin
service. Java needs exact Protobuf 35.1 and the checksum-pinned gRPC-Java 1.84.0
compiler installed above; Python uses its pinned `grpcio-tools` extra.
Use `make generate-check` for read-only freshness verification and `make generate`
only when intentionally updating sources. Do not skip freshness checks, replace
missing tools with cached expected output, or retry a remote quota failure in a
loop. Empty, stale and unexpected generated inventories fail closed.

## Related documents

- [Architecture](ARCHITECTURE.md)
- [Testing](TESTING.md)
- [Resource governance](RESOURCE_GOVERNANCE.md)
- [Delivery plan](DELIVERY_PLAN.md)
- [Requirements traceability](REQUIREMENTS_TRACEABILITY.md)
- [Product requirements](PRD.md)
