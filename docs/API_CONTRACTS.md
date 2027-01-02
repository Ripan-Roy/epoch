# Epoch API Contracts

**Status:** Target contract; Protobuf definitions not yet frozen  
**Date:** 22 July 2026

This document defines the native data, regional administration, and hosted
management API shape. It is intentionally more concrete than the product
catalog in [PRD.md](PRD.md), while leaving exact field numbers to the versioned
files under `spec/proto`. Observable behavior is defined in
[SEMANTICS.md](SEMANTICS.md), trust boundaries in [SECURITY.md](SECURITY.md), and
component ownership in [ARCHITECTURE.md](ARCHITECTURE.md).

No current HTTP scaffold route or Rust structure is a frozen public contract.

## 1. API surfaces

Epoch has three contract families:

1. **Native data API:** high-throughput gRPC with streaming and batching;
   selected low-rate operations may have HTTP/JSON mappings.
2. **Regional administration API:** Rust-owned gRPC for resources, placement,
   operations, backup, restore, drain, and cluster lifecycle.
3. **Hosted management API:** Go-owned REST/JSON for the console, Terraform, and
   customer automation, plus private gRPC between Go services.

Compatibility gateways translate RESP3, Kafka, AMQP, MQTT, CloudEvents, and
future cloud-compatible HTTP facades into the native typed operations. They are
not alternate internal state owners.

Proposed package layout:

```text
epoch.common.v1
epoch.cache.v1
epoch.stream.v1
epoch.queue.v1
epoch.bus.v1
epoch.schema.v1
epoch.transaction.v1
epoch.admin.v1
epoch.control.v1
```

## 2. Naming and identity

The managed canonical name is:

```text
organizations/{org}/projects/{project}/environments/{environment}/
namespaces/{namespace}/{collection}/{resource}
```

Collections include `caches`, `tables`, `streams`, `queues`, `buses`,
`subscriptions`, `schemas`, `pipes`, `connectors`, and `policies`. Standalone
mode permits a local shorthand, but responses return a canonical name beneath a
synthetic local organization/project/environment.

Names are human-readable and unique within their parent. IDs are immutable,
opaque 128-bit values in a canonical text encoding. SDKs must not infer time,
region, or ordering from an ID even if an implementation uses a time-sortable
encoding.

The following identities are distinct:

- request ID for tracing;
- idempotency/request token for semantic deduplication;
- event or message ID;
- resource generation and tablet/leader epoch;
- producer, consumer-group, session, lease, and transaction epochs;
- logical stream offset or commit position.

## 3. Common messages

### Request context

Every mutation carries or derives:

- `request_id`;
- `idempotency_key` for data mutations or `request_token` for administration;
- client library/version and negotiated capabilities;
- deadline;
- trace context;
- expected resource generation, tablet epoch, producer epoch, session epoch, or
  lease token where the operation requires it.

Authentication identity is derived from the TLS connection and authenticated
metadata. A client cannot assert its own principal, roles, tenant, or internal
forwarding context in a request body.

### Event envelope

The native envelope contains:

- opaque event ID;
- source, type, optional subject, and event time;
- optional partition/ordering key;
- bounded string or byte headers;
- content type and schema reference;
- W3C trace context;
- raw `bytes` payload;
- optional deliver-at, TTL, priority, dedupe, and transaction attributes;
- bounded namespaced protocol extensions as bytes.

The payload is not `google.protobuf.Struct`. JSON is one content type. Gateways
must preserve an unsupported protocol field in a declared extension or report a
lossy translation; they must not silently discard it.

### Write receipt

Every successful mutation returns a common receipt with:

- request/idempotency token and immutable record identity;
- resource ID, generation, and tablet/leader epoch;
- logical position, partition, and offset where applicable;
- configured and achieved durability;
- replica acknowledgement count and commit time;
- `NEW`, `DUPLICATE`, or `REPLAYED` disposition;
- original position for a duplicate;
- route-plan or schema version where applicable;
- current geo checkpoint/lag when requested.

A receipt is the proof of the stated success point. A 2xx/OK response without a
receipt is not a successful native write.

### Resource representation

Administrative resources use:

```text
metadata: id, name, parent, labels, tags, generation, create/update/delete times
spec:     desired typed profile, guarantees, limits, placement, policy references
status:   observed_generation, catalog_generation, conditions, achieved placement, endpoints, operation
```

`spec` is declarative. `status` is service-owned and cannot be supplied by a
client. Profile kind and immutable identity cannot change in place.

`ResourceStatus.tablets` reports one descriptor per routable shard:

- tablet ID and consensus-group ID as separate nonzero identities;
- shard index, immutable workload profile, tablet epoch, and resource
  generation;
- desired replica count separately from assigned and observed voter node IDs;
- immutable bootstrap voters and an optional learner-first target voter set;
- reachable committed voters, observed leader node ID, and tablet lifecycle
  phase.

An empty voter list or leader ID does not mean the desired placement has been
achieved. Callers must use the phase and conditions, and data requests must
carry the resource generation and tablet epoch returned by routing. The
experimental regional runtime now allocates, commits, materializes, discovers,
and generation/epoch-fences these identities across several independent
three- or five-voter groups. `generation` and `observed_generation` are the Go
desired-state clock. `catalog_generation` is the Rust Catalog cursor and equals
every returned tablet's `resource_generation`. A placement-policy-only change
can therefore report desired/observed generation 8 with Catalog/tablet
generation 7. Membership maintenance consumes neither clock: an active target
makes control status `pending`, while group epoch, exact Catalog resource
generation, and the committed Catalog plan fence every step.
Its `/experimental/v1/regional/*` routes remain an alpha verification surface,
not the versioned application contract. The separate fully qualified regional
Stream v1 route is the first authenticated native adapter over those same
identities. See [ADR-0009](adr/0009-regional-tablet-catalog.md) and
[ADR-0017](adr/0017-regional-stream-v1-and-sdk-routing.md).

## 4. Native services

### CacheService

- `Get` and `BatchGet`
- `Mutate` with a typed operation union for Set/Delete/Increment/CAS and data
  structure operations
- `BatchMutate` with declared atomicity and routing key
- `Scan` with opaque, bounded-lifetime continuation token
- `WatchChanges` for resources with change capture enabled

A request for atomic cross-shard mutation is rejected unless it names a
supported transaction. Replica reads require an explicit consistency choice.

### StreamService

- bidirectional `Produce` with per-record results and bounded in-flight credit;
- server-streaming `Fetch` with partition, start position, isolation, byte and
  record limits;
- `ListOffsets` for earliest/latest/time lookup;
- `ConsumerSession` for native group join, heartbeats, assignment, revoke, and
  progress;
- `CommitOffsets`, `FetchOffsets`, and explicit `ResetOffsets`.

One bad record does not make an entire non-atomic Produce batch ambiguous;
results are correlated by client sequence. A transactional batch follows the
transaction result instead.

### QueueService

- bidirectional `Send` with per-message receipts;
- bidirectional `Receive`, where clients grant and replenish delivery credit;
- batch `Settle` with Ack/Nack/Release/Reject and a per-item result;
- batch `ExtendLease`;
- `GetMessage`/`Peek` for authorized diagnostics;
- administration-only preview/redrive methods on the regional API.

Each delivery carries an opaque lease token. Clients return the token unchanged
and must not parse it. Batch settlement is not all-or-nothing unless an explicit
same-tablet transaction is requested.

### BusService

- bidirectional `Publish` with ingress receipts;
- `Pull`/`StreamingPull` for pull subscriptions;
- settlement operations that reuse the Queue lease contract;
- archive search and replay through audited, long-running administration
  operations.

Subscription, filter, transform, target, webhook, and retry configuration are
resources, not ad hoc Publish parameters.

### SchemaService

- `ResolveSchema` and `Validate` on the data path;
- revision, compatibility, ownership, deprecation, and discovery operations on
  the administration path.

A resource chooses producer, broker, both, or disabled validation. A rejection
returns schema revision and bounded violation details without reflecting secret
or excessively large payload content.

### TransactionService

- `InitProducer` returns producer ID and epoch;
- `Begin` returns a bounded transaction ID/deadline;
- `AddParticipants` is internal or capability-gated;
- `Commit`, `Abort`, and `GetTransaction` resolve the durable coordinator
  decision.

Commit timeout is an unknown outcome until `GetTransaction` returns committed
or aborted. Clients cannot assume timeout means abort.

### MutationStatusService

`LookupMutation` accepts resource, operation kind, principal scope, and
idempotency token. It returns:

- `PENDING`;
- `COMMITTED` plus the original receipt;
- `REJECTED` plus the definite error;
- `NOT_COMMITTED`, when the authority can prove no commit and resubmission with
  the same token is safe;
- `EXPIRED_UNRESOLVED`, when evidence aged out before resolution.

## 5. Regional administration

`RegionalAdminService` provides:

- `PlanResourceChange` and `ApplyResource`;
- `Get`, `List`, and `WatchResources`;
- soft `DeleteResource` and separately authorized `PurgeResource`;
- `DrainNode`, `TransferLeader`, `Rebalance`, `Repair`, `Split`, and supported
  merge operations;
- `CreateBackup`, `ValidateBackup`, `Restore`, and point-in-time operations;
- cluster membership, version/capability, policy-bundle, and schema management.

Every mutation has a request token and expected generation. Applying the same
token and semantic spec returns the same operation. Reusing it with a different
spec is a conflict.

Risky work returns an `Operation` with state:

```text
PENDING -> RUNNING -> SUCCEEDED
                  -> FAILED
                  -> CANCELLING -> CANCELLED
```

Cancellation is best effort. An operation reports whether a point of no return
was crossed. Delete is recoverable during its configured window; Purge is a
separate irreversible operation with stronger authorization and preview.

List methods use opaque page tokens bound to query, scope, and a bounded
snapshot. Watch resumes from an opaque resource version and returns an explicit
compaction error when that version is no longer available.

The current generated `epoch.v1.RegionalAdminService` is a bounded Go-hosted
bridge with `ApplyResource`, atomic `BatchApplyResources`, `GetResource`,
`ListResources`, `DeleteResource`, `GetOperation`, and resumable
`WatchResourceChanges`. Apply validates a fully qualified data-bearing resource,
profile/kind agreement, nonzero shard count, and an explicit replica count of
three or five. `ResourceSpec.placement` can require allowed regions, minimum
zone and rack counts, a node class, and excluded physical node IDs. Before Rust
catalog mutation, Go authenticates to every configured node, verifies a complete
consistent inventory, and checks incremental group capacity. Unsatisfied
constraints fail before catalog apply.
The node-local control inventory is read in at most 128-resource keyset pages;
every page is bounded below 768 KiB and must retain one Catalog high-water
cursor. Go rejects reordered, oversized, non-advancing, or cross-cursor pages
instead of constructing a partial capacity view.
Desired state and operation outcomes are replicated by the Rust Catalog rather
than a process-local Go database. Single-resource apply attempts immediate
reconciliation and returns pending desired state when the region is unavailable.
Batch apply commits 1–128 distinct, canonical-name-sorted desired resources as
one all-or-nothing command and leaves materialization observable as a later
reconciliation phase. Definitive conflicts fail; exact apply and delete retries
return their original result without applying the mutation twice. Managed
delete removes desired and native Catalog state in one lease-fenced command and
derives the native generation within that replicated transition. It does not
trust the asynchronously published status generation, so a crash after native
materialization but before status publication cannot poison the delete token.

`GetOperation` requires the caller to provide the exact affected resource-name
set and pass read authorization for every name; a token alone is never an
authorization capability. An uncommitted proposal has no durable identity set,
so lookup returns not found until its committed success or rejection can be
authorized exactly. A completed operation also exposes `command_kind`; desired
and managed delete operations expose the retained, presence-aware caller
`expected_generation` when the public request had one; the controller's
mandatory internal desired-generation fence is never exposed as that field. The generated gRPC
field is an optional `uint64`; the internal authority JSON represents the same
value as a decimal string. Delete replay compares this command precondition,
not the mutation's result generation, because a
missing-resource result can return a nonzero tombstone high-water mark.
Omitted, explicit zero, and explicit nonzero preconditions are distinct token
bindings for both desired and managed deletion. A completed exact token is
resolved before a recreated resource's current-generation check; it returns
the old result and cannot delete the new incarnation. Changing precondition
presence or value under that token fails as a conflict.
`WatchResourceChanges` reads bounded global Catalog pages
and filters events by requested scope plus the authenticated principal.
Each streamed response includes `earliest_cursor`, the current
`latest_cursor`, and the inclusive scanned `next_cursor`. Clients resume with
`after_cursor = next_cursor`; they must not jump directly to `latest_cursor`
when another bounded page may exist. A compacted or future cursor fails
explicitly instead of silently skipping state. Cursor `0` means “from the
beginning” only while `earliest_cursor == 1`; once compaction advances the
retention floor, cursor `0` is stale and the caller must resynchronize from a
linearizable inventory snapshot.

For Cache resources, `ResourceSpec.configuration` is a strict object containing
an optional matching `shard_count`, per-shard `max_entries`, optional
`default_ttl_ms`, and `eviction`. Go forwards it to the Rust catalog; Rust
validates and normalizes it, persists it with the catalog resource, and
materializes every voter from that committed value. Supported eviction values
are `no_eviction`, all-key LRU/LFU/random, and volatile LRU/LFU/random/TTL.
Configuration is immutable within one resource generation in the current alpha.
Omission preserves the legacy unconfigured/default catalog encoding so an
upgrade cannot turn an exact old retry into a different command.

The public management subset has bounded list pages but no opaque list
continuation, plan,
backup, repair, or purge surface. Operation lookup and change streaming cover
the committed desired/status lifecycle; they do not yet advertise a bounded
request-token retention window or replace a general long-running workflow API.
Catalog admission reserves room for a maximum-size durable capacity rejection.
If repeated unique rejections exhaust that finite reserve, the Catalog persists
a capacity growth seal and compacts full snapshot-capacity outcomes into exact
request-token/canonical-command-digest bindings plus bounded command kind,
affected-resource identities, and delete precondition metadata. Reads remain available;
ordinary commands and no-op deletes persist the compact binding and receive
non-mutating capacity rejections. A delete may commit only when it removes live
state and strictly reduces the complete encoded snapshot, so authorized cleanup
can proceed incrementally without consuming more capacity. Ordinary admission
resumes only after the full rejection reserve is restored. Snapshot v9 retains
the compact ledger after that transition, so exact retries replay and changed
command bytes conflict even after the original proposal leaves the consensus
retry suffix. Regional admission checks the durable binding before proposing;
the tablet defensively commits a deterministic conflict receipt if a changed
compacted retry nevertheless reaches applied replay. Compacted outcomes remain
available to `GetOperation` after exact affected-resource authorization. The
one rejection that triggers a terminal seal cannot be retained when the compact
ledger is full and may require operator resolution after an ambiguous disconnect.
If the compact ledger itself fills, snapshot v10 rejects every mutation,
including cleanup, until operator-led migration or horizontal sharding.
The one-time legacy import is one atomic command and currently accepts at most
4,096 generation records, subject to the 512 KiB command and 4 MiB native
application-checkpoint envelope; a larger former registry fails startup and requires
an explicit migration tool before upgrade. A legacy one-replica StatefulSet
must update and become ready at ordinal zero before the operator scales it to
the three-replica control topology. A former local key with no organization,
project, or environment is imported under `epoch-legacy/local/default` while
preserving namespace, kind, name, desired/status state, and its generation
high-water mark. The same mapping applies to tombstones. A collision with an
already-qualified key fails before the Catalog import request is sent.
Catalog consensus transactionally persists desired resources, observed status,
generation tombstones, original request-token outcomes, and watch cursors
before acknowledgement. A replicated TTL/fence lease serializes native
reconciliation across multiple Go instances. Controller-generated lease,
status, reconciliation, and membership outcomes retain only a small internal
suffix; public operation outcomes remain durable until a separately
specified retention policy is introduced. Membership attempt identity binds
the complete lease and capacity observation, so changed capacity can retry a
recoverable rejection. Lease-fenced mutations use the greater of the supplied
time and replicated control clock, preventing a standby read/commit race from
binding a valid public request to a non-monotonic rejection. Native Catalog
checkpoint v2 stores raw Catalog bytes, omits duplicated retry receipts, and
reconstructs public replay responses from retained token outcomes. It reserves
64 bytes inside the 4 MiB application envelope for its fixed binary header and
keeps legacy v1 images readable. A later checkpoint may accept a missing
internal receipt only when the installed application image already covers that
proposal commit index. The Go authority adapter reads at most 5 MiB from any
Rust response: the 4 MiB Catalog checkpoint ceiling plus 1 MiB for the HTTP
mutation/operation envelope. This admits a valid atomic batch response larger
than 1 MiB without making authority reads unbounded. The watch history
retains at most 4,096 changes and expires its oldest prefix sooner whenever the
complete encoded Catalog image would otherwise exceed the admitted checkpoint
budget.
If expiring the complete change-history prefix still cannot admit a command,
the committed result is a durably token-bound `capacity_exceeded` rejection
against unchanged business state. Exact retries replay it and a different
command cannot rebind the token even after later deletion frees capacity;
snapshot admission never becomes a post-consensus applier failure.

## 6. Hosted management API

The Go API exposes organization/project/environment lifecycle, entitlements,
global desired topology, budgets, billing, fleet operations, and console views.
It stores a desired generation and reconciles through the Rust regional API.

Hosted success means the desired change is durably accepted by the management
system. A resource is ready only when regional `observed_generation` matches and
its conditions satisfy the requested placement and guarantee. APIs and the
console must distinguish `accepted`, `reconciling`, `ready`, `degraded`, and
`failed`.

The managed and Catalog clocks are intentionally separate. Go increments
`generation` for every accepted desired-state change, including policy that is
not stored in the Rust data-plane resource. After successfully reconciling that
intent it sets `observed_generation` to the same value. It sends the prior
`catalog_generation` as Rust optimistic concurrency for a live resource and
accepts either an exact no-op cursor or the next cursor. Creation sends zero;
recreation may return a higher positive cursor because Rust retains its deleted
generation internally. The observed Catalog cursor then fences every tablet
route and later delete. It must be nonzero for an observed resource,
never exceed `observed_generation`, and equal every tablet
`resource_generation`. Legacy persisted status without the additive field uses
its observed generation as the compatible Catalog cursor.

Go does not expose or synthesize data-path receipts and never reads Epoch data
files.

The provisional Go HTTP item API accepts the complete management identity:

```text
GET    /v1/resources/{organization}/{project}/{environment}/{namespace}/{kind}/{name}
DELETE /v1/resources/{organization}/{project}/{environment}/{namespace}/{kind}/{name}
```

All three tenant segments are required. These routes authorize the same exact
tenant scope as gRPC and preserve the full key when delegating managed deletion.
DELETE supports `Idempotency-Key` and the presence-aware `If-Match` generation
precondition; exact retries retain the original outcome. The existing
`/v1/resources/{namespace}/{kind}/{name}` local/legacy route remains unchanged
and does not select a fully qualified managed resource implicitly. Management
HTTP uses kind `event_bus`; the corresponding native Rust route uses
`event-bus`. No alias or durable identity is rewritten.

The browser-facing alpha inventory is:

```text
GET /v1/regional/resources
```

It returns only fully qualified managed resources. Each row contains canonical
name, kind/profile, desired, observed, and Catalog generation, reconciliation
phase and message, desired shard count, and the achieved tablet placement.
Resource generation, observed generation, Catalog generation,
tablet/group/epoch/resource-generation IDs, voter node IDs, and optional leader
node ID are JSON decimal strings so a browser cannot lose 64-bit precision.
Desired replicas and observed voters are separate fields; an authority outage
returns `pending` with no current tablet placement rather than retaining a
stale leader claim, while retaining the last durable Catalog cursor for safe
retry.

Cache rows additionally expose the safe desired `cache_configuration` fields:
entry capacity, nullable default TTL, and eviction policy. The BFF does not
invent runtime policy from a profile name, and the console renders these values
next to the managed resource so operators can compare intent with serving
placement.

Every newly managed regional resource also requires `governance` beside its
identity and `spec`: canonical owner, cost center, `public`/`internal`/
`confidential`/`restricted` classification, and at most 32 bounded custom tags.
Environment remains in `ResourceName`; it is not duplicated as mutable
governance metadata. Go persists the canonical value and forwards it to the
Rust catalog. A governance change is generation-fenced desired state.

`GET /v1/resources` and `GET /v1/regional/resources` accept `owner`,
`cost_center`, `classification`, and repeated `tag=key=value` exact-match
filters with AND semantics. The browser response includes the governance value
and a deterministic `cost_attribution` array containing `resource_count` and
desired `shard_count` grouped by cost center and classification. Authorization
filters resources before aggregation. Counts are allocation drivers, not
metering, rates, currency, or billing. See
[Resource Governance](RESOURCE_GOVERNANCE.md).

The optional `placement` object contains requested region/zone/rack/class and
node-exclusion constraints, achieved zone/rack counts, and policy-protected
configured-endpoint topology plus maximum/used/available consensus-group
counts. Node and voter IDs remain decimal strings. Each tablet separately
reports assigned, immutable bootstrap, active target, committed, and reachable
voters. These fields expose serialized automatic policy repair,
failure-domain repair, and load rebalance; they do not claim transactional
reservation across resources or several controller instances.

The Rust node-local alpha inventory used by Go is:

```text
GET /experimental/v1/regional/topology
```

It requires `topology.read`, reports the fixed peer-derived voter set, and
computes live used groups as catalog group 1 plus materialized tablets. Go
requires a complete consistent response from every configured endpoint before
any mutation. Capacity failures use `consensus_group_capacity` and retain the
limiting node, required groups, and available groups in the internal admission
error. Joint zone/rack layouts with no valid voter combination use
`incompatible_failure_domains`; the current public status exposes either stable
reason in its message.

The same response includes node-local regional maintenance observations:

```json
{
  "maintenance": {
    "enabled": true,
    "interval_ms": 100,
    "passes": 42,
    "tablets_examined": 210,
    "leader_passes": 70,
    "due_operations": 5,
    "proposals_submitted": 5,
    "pending_operations": 0,
    "errors": 0,
    "last_pass_at_ms": 1786630000000
  }
}
```

These cumulative counters reset with the node process and require
`topology.read`; they are operational evidence, not replicated product state.

The always-enabled Epoch-target worker has a separate node-local observation:

```json
{
  "epoch_target_delivery": {
    "enabled": true,
    "interval_ms": 100,
    "passes": 42,
    "tablets_examined": 210,
    "leaders_examined": 70,
    "subscriptions_examined": 8,
    "leases_acquired": 8,
    "queue_enqueued": 4,
    "stream_appended": 4,
    "retry_scheduled": 0,
    "dead_lettered": 0,
    "errors": 0,
    "last_pass_at_ms": 1786630000000
  }
}
```

`last_error` appears only after an error and may name an unresolved or stale
target route; it never contains event payload bytes.

The response also exposes automatic local consensus checkpoint observations:

```json
{
  "checkpoints": {
    "enabled": true,
    "interval_ms": 1000,
    "min_applied_entries": 1024,
    "passes": 42,
    "groups_examined": 336,
    "eligible_groups": 8,
    "checkpoints_created": 8,
    "compacted_log_entries": 8192,
    "errors": 0,
    "last_pass_at_ms": 1786630000000,
    "groups": [{
      "group_id": "1",
      "group_epoch": "1",
      "applied_index": "2048",
      "checkpoint_index": "2048",
      "retained_log_first_index": "2049"
    }]
  }
}
```

Counters are process-local. Group/index observations come from each durable
local consensus actor and remain decimal strings. See ADR-0028.

The TypeScript console calls this Go endpoint only. Browser CORS is granted to
exact HTTP(S) origins configured by `EPOCH_CONTROL_ALLOWED_ORIGINS`; wildcards,
paths, query strings, opaque origins, and credentials are rejected. Requests
without `Origin` remain available to non-browser clients, but every `/v1`
request still requires bearer authentication.

### 6.8 Identity authentication and authorization

The managed and regional beta accepts the backward-compatible fingerprint
policy in `spec/auth/bootstrap-policy-v1.schema.json` or the OIDC-capable policy
in `spec/auth/identity-policy-v2.schema.json`. HTTP callers send `Authorization:
Bearer <token>`; gRPC callers send the same value in `authorization` metadata. A
caller may also send one printable
`X-Request-ID`/`x-request-id` of at most 128 bytes. The server generates a safe
identifier otherwise and returns it in the response.

Policy v2 verifies pinned OKP/Ed25519 (`EdDSA`) JWT access tokens offline. Exact
issuer, audience and key ID, bounded lifetime/skew, optional `nbf`, stable `sub`
and `jti`, configured roles, and all four tenant-scope claims are required.
Actions come only from the policy role map. Canonical base64url, integer time
claims, and unambiguous JSON are mandatory. Unknown algorithms/keys/roles and a
SHA-256-revoked `jti` fail closed. Policy files and pinned keys are loaded at
startup; discovery, remote JWKS refresh, RS256/ES256, and hot reload are not in
this beta contract.

Health endpoints and CORS `OPTIONS` are public. Missing, malformed, repeated, or
invalid credentials fail before a managed or regional handler runs. HTTP
returns `401 {"code":"unauthenticated",...}` and gRPC returns
`UNAUTHENTICATED`. An authenticated principal without the action or tenant
scope receives HTTP `403 {"code":"permission_denied",...}` or gRPC
`PERMISSION_DENIED`.

The implemented action mapping is:

| Boundary | Operation | Required action |
|---|---|---|
| Go HTTP/gRPC | Apply resource | `resource.apply` |
| Go HTTP/gRPC | Delete resource | `resource.delete` |
| Go HTTP/gRPC | Get/List/inventory | `resource.read` |
| Go HTTP | Export authorization history | `audit.read` |
| Rust regional | Catalog PUT | `catalog.apply` |
| Rust regional | Catalog DELETE | `catalog.delete` |
| Rust regional | Catalog GET | `catalog.read` |
| Rust regional | Shard route GET | `route.read` |
| Rust regional | Typed data GET | `data.read` |
| Rust regional | Event Bus archive replay/delivery query POST | `data.read` |
| Rust regional | Typed data mutation | `data.write` |
| Rust regional | Create regional backup | `backup.create` |
| Rust regional | Read node topology | `topology.read` |
| Rust regional | Export authorization history | `audit.read` |

Single-resource operations authorize the fully qualified
organization/project/environment/namespace before lookup or mutation.
Collections require the read action and filter each returned record by scope;
an unauthorized tenant record is not disclosed. `epoch-control` uses the
separate workload credential from `EPOCH_CONTROL_REGIONAL_TOKEN` for every Rust
authority request. Authorization decisions never place that credential in
errors or audit fields.

Both public boundaries append authentication failures and authorization
allow/deny decisions to an owner-only, fsynced, SHA-256-linked NDJSON journal
before an allowed operation continues. The Go control plane uses
`EPOCH_CONTROL_AUDIT_PATH`; each regional Rust node uses `EPOCH_AUDIT_PATH` or
defaults to `<EPOCH_DATA_DIR>/audit.ndjson`. A write or detected integrity
failure makes the journal unavailable and a protected allow path returns HTTP
`503 {"code":"audit_unavailable",...}` or gRPC `UNAVAILABLE`.

Authorized callers read bounded tenant-filtered pages through:

```http
GET /v1/audit/events?after_sequence=0&limit=100
GET /v1/admin/audit/events?after_sequence=0&limit=100
```

The first path is the Go control-plane journal; the second is one Rust node's
journal. `limit` defaults to 100 and must be 1–1,000. Each query parameter may
occur at most once and decimal cursors are canonical unsigned integers. The
response contains `records`, `next_sequence`, and `end_of_journal`. Sequences
and event times are decimal strings. Reading is itself audited, the complete
chain is verified before export, and records outside the caller's scope are not
returned. The stable record is defined by
`spec/auth/audit-journal-v1.schema.json`; the two paths are separate per-process
histories, not a globally ordered merged stream.

## 7. Typed errors

Errors use `google.rpc.Status` with stable typed details. Message strings are for
humans and are not a retry contract.

| Detail | Canonical gRPC code | Meaning | Default client action |
|---|---|---|---|
| `NotLeader` | `UNAVAILABLE` | Route/leader epoch is stale | Refresh/redirect and retry same token |
| `Fenced` | `FAILED_PRECONDITION` | A newer owner epoch exists | Rejoin or reacquire; do not replay as old owner |
| `QuorumUnavailable` | `UNAVAILABLE` | Required commit set is unavailable | Back off; retry same token |
| `UnknownCommit` | `ABORTED` | Request may have committed | Lookup, then retry same token only |
| `Throttled` | `RESOURCE_EXHAUSTED` | Named quota/resource is limiting | Honor retry-after and reduce load |
| `SchemaRejected` | `INVALID_ARGUMENT` | Payload violates selected revision/policy | Correct input; do not retry unchanged |
| `Conflict` | `ABORTED` | Generation, CAS value, or token fingerprint differs | Read current state and reconcile |
| `UnsupportedSemantic` | `UNIMPLEMENTED` | Requested guarantee/translation is not supported | Change request; never silently downgrade |
| `PlacementUnsatisfied` | `FAILED_PRECONDITION` | Topology cannot meet resource policy | Change placement/capacity or wait for repair |
| `LeaseLost` | `FAILED_PRECONDITION` | Lease is expired, settled, or fenced | Stop processing/settling that delivery |
| `TransactionAborted` | `ABORTED` | Coordinator durably aborted | Begin a new transaction if safe |
| `OffsetOutOfRange` | `OUT_OF_RANGE` | Requested data is no longer retained or not yet valid | Use returned earliest/latest bounds |
| `CapabilityMismatch` | `FAILED_PRECONDITION` | Client/node versions cannot provide a feature | Negotiate supported capability or upgrade |
| `RecordTooLarge` | `RESOURCE_EXHAUSTED` | Payload exceeds named limit | Reduce or use object-reference pattern |
| `DataCorruption` | `DATA_LOSS` | Verification failed and no safe result exists | Do not auto-retry writes; escalate/repair |

Standard `UNAUTHENTICATED`, `PERMISSION_DENIED`, `NOT_FOUND`, and
`INVALID_ARGUMENT` codes retain their normal meanings and are not automatically
retryable.

Error details include request/resource identity, observed and required epochs,
retry-after, safe endpoint hints, current generation, limiting quota, and a
bounded diagnostic ID as relevant. They never echo credentials or unrestricted
payload content.

For a mutation, a server-generated error also declares outcome certainty when
known: `DEFINITE_NOT_COMMITTED` or `UNKNOWN`. For example, admission throttling
before proposal is definite, while quorum loss after append is unknown and is
paired with `UnknownCommit`. A connection loss that prevents the detail from
arriving is always treated as unknown.

## 8. Retry and cancellation contract

SDKs implement these rules:

1. Reads may retry on `NotLeader` or transient `UNAVAILABLE` within the original
   deadline and consistency request.
2. A mutation is automatically retried only with the identical idempotency token
   and semantic payload.
3. A transport loss after bytes were sent is treated as unknown even if no
   server detail was received.
4. `UnknownCommit` triggers status lookup before a business operation creates a
   new token.
5. `Fenced`, `LeaseLost`, authorization, validation, and data-corruption errors
   are not blind-retryable.
6. `Throttled` honors server retry-after plus jitter and consumes no hidden
   unbounded retry budget.
7. Ack retry uses the same lease token. A consumer never turns `LeaseLost` into
   Ack success.
8. Transaction Commit/Abort timeout is resolved through transaction lookup.

Cancellation stops client interest; it does not roll back a mutation that may
already be committed. The status lookup path remains available for the token.
SDKs expose retry budget, attempt count, final detail, and original receipt.

## 9. Idempotency retention

The service retains token outcome and payload fingerprint for at least the
resource's advertised idempotency window. The response exposes the expiry where
useful. A caller that needs a longer business dedupe window must use a durable
business key or inbox/outbox; it cannot assume Epoch remembers every token
forever.

Tokens are tenant-scoped and are never deduplicated across principals or
namespaces. A protocol gateway maps native producer sequences, message IDs, or
dedupe IDs into this mechanism without broadening their documented scope.

## 10. Webhook delivery contract

Webhook attempts include stable delivery/event IDs, attempt number, target
subscription, timestamp, content type, trace context, idempotency key, and a
versioned signature. Security and URL restrictions are defined in
[SECURITY.md](SECURITY.md).

By default:

- configured 2xx responses acknowledge delivery;
- 429 and 5xx responses are retryable;
- network timeout/reset is unknown to the target and therefore retryable with
  the same delivery ID;
- other 4xx responses are terminal and dead-lettered unless policy explicitly
  classifies them otherwise;
- redirects are not followed by default.

Response bodies are size-bounded and never interpreted as commands unless a
future connector contract explicitly defines that behavior.

## 11. Versioning and compatibility

Within a `v1` Protobuf package, changes are additive. Field numbers and enum
values are never reused. Unknown enum values survive translation or fail with a
capability detail where acting without understanding them is unsafe.

During a rolling upgrade, clients and nodes negotiate capabilities. A feature is
enabled only when every required participant can read and preserve it. Buf
breaking checks, generated-code freshness, golden wire fixtures, and named
client-version suites run in CI.

Compatibility gateways publish four states for each behavior: supported,
partially supported, translated, and unsupported. A request that cannot preserve
the selected durability, ordering, settlement, or transaction behavior fails
explicitly.

## 12. What is implemented now

The current scaffold exposes provisional Rust domain structs, in-memory profile
methods, standalone receipt metadata, JSON/HTTP profile routes, a CLI,
`/healthz` and `/readyz`, and a small local WAL. The two health routes currently
report the same in-process engine state.

On a fresh data directory, the runnable node opens one exclusively owned
segmented WAL at `$EPOCH_DATA_DIR/engine-wal/segment-*.wal`; `engine.wal` is its
activation marker and cross-version lock. The node reports a `local_durable`
guarantee ceiling. Streams and Queues may select `volatile` or `local_durable`.
Durable Stream creation, append, and offset mutations and durable Queue
creation, enqueue, lease, settlement, redrive, and maintenance commands are
fsynced before becoming visible and replayed on restart. Cache and Event Bus
still accept only `volatile`, and every replication or geo mode is rejected.

Standalone Event Bus creation accepts `durability`, `archive`, and optional
`max_subscriptions`/`max_archive_events`; the shared configuration codec also
defaults `delivery_outbox: false` and `max_outbox_deliveries: 100000`.
Standalone engine creation rejects `delivery_outbox: true` because its public
routes do not mount the replicated lease/settlement protocol. The experimental
Bus tablet forces it on internally. Capacity values must be non-zero and cannot
exceed 100,000 subscriptions or 10,000,000 archived/outbox records. Replay
responses are capped at 10,000 records. Route-plan and publish positions are
checked counters; capacity or counter exhaustion rejects atomically.

The v1 frames retain their checksum and global sequence across segment
boundaries. Segment rotation targets `--wal-segment-bytes` /
`EPOCH_WAL_SEGMENT_BYTES` (64 MiB by default), but rotation is not retention or
compaction. A frame is never split, so one frame larger than the target may
occupy an otherwise empty segment. A versioned, checksummed manifest records the
exact committed topology, lengths, sequences, and file checksums. Recovery may
discard only an uncommitted suffix of the active segment. Missing or truncated
committed data, an unexpected or changed segment, metadata mismatch, checksum
failure, or sequence discontinuity fails startup.

A pre-existing valid legacy `$EPOCH_DATA_DIR/engine.wal` remains the active
single-file WAL. The current binary replays and continues appending to it and
does not create `engine-wal/`, preserving safe offline downgrade behavior.
Fresh segmented activation replaces an invalid-to-old-readers staging marker
only after the new layout is durable. Mixed histories without that marker are
rejected; legacy migration is not yet automatic.

When `EPOCH_REGIONAL_RUNTIME_ENABLED=true`, the configured consensus identity
and peer listener start the catalog and multi-group runtime instead of a
single-profile probe. `EPOCH_REGIONAL_MAX_GROUPS` bounds the catalog plus data
groups; catalog group 1 is reserved. The provisional HTTP routes are:

```text
GET    /experimental/v1/regional/catalog
GET    /experimental/v1/regional/catalog/resources/{org}/{project}/{environment}/{namespace}/{kind}/{name}
PUT    /experimental/v1/regional/catalog/resources/{org}/{project}/{environment}/{namespace}/{kind}/{name}
DELETE /experimental/v1/regional/catalog/resources/{org}/{project}/{environment}/{namespace}/{kind}/{name}
POST   /experimental/v1/regional/catalog/tablets/{tablet_id}/membership
GET    /experimental/v1/regional/resources/{org}/{project}/{environment}/{namespace}/{kind}/{name}/shards/{shard}
*      /experimental/v1/regional/resources/{org}/{project}/{environment}/{namespace}/{kind}/{name}/shards/{shard}/data/{operation}
```

The membership request requires cluster-scoped `catalog.apply` authorization,
an idempotency token, the exact tablet epoch and resource generation, and one
sorted three- or five-node target. It must replace exactly one current voter.
Epoch commits the plan first; the regional controller then adds the incoming
node as a learner, verifies it through the leader commit index, commits joint
consensus, and finalizes Catalog state. Concurrent, stale, multi-voter, and
direct placement changes fail closed. See
[Learner-first voter replacement](VOTER_REPLACEMENT.md). The Go reconciler calls
this route automatically only after fresh inventory proves the target satisfies
policy, capacity, and reachability gates. Applying a new desired generation and
planning the operational move occur in separate reconciliation passes.

The versioned regional Stream application route is:

```text
GET /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/streams/{name}/shards/{shard}
*   /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/streams/{name}/shards/{shard}/{operation}
```

`GET` on the shard base performs discovery. The current Go, Java, and Python
SDK contract maps `records[/batches|consume]`,
`groups/{group}/{offsets|lag|records|claim|claimed-records}`, shard-zero
`groups/{group}/sessions[...]`, `retention[/maintenance]`, `state`,
`transactions/{id}`, `tier/objects`, `captures/{id}`,
`capture-schedules/{id}`, and `partitions/advice` to the replicated tablet
owned by the selected logical shard.
Retention reads use the same default leader ReadIndex barrier. The stable
adapter removes the generic `kind` and `data`
segments but does not introduce another log or state store.

The unreleased native shard operation `GET follow?offset=0&frames=4`
requires a u64 starting offset and 1–64 frames. Unknown and repeated fields
fail validation. It uses scoped `data.read` authorization at admission and
requires the generation and tablet epoch headers. Each frame rechecks the
route and performs a leader ReadIndex barrier. Local stale reads are rejected.

A 200 response contains exactly the requested number of LF-terminated UTF-8
JSON objects as `application/x-ndjson`, each at most 16 MiB including LF.
The [wire fixture](../tests/fixtures/stream-follow.ndjson) fixes the exact
shape. Each frame carries generation, tablet epoch, logical shard index,
linearizable read evidence, a decimal `next_offset` and a nullable `record`.
A record uses the existing committed fetch representation. The cursor advances
to its offset plus one, allowing gaps from compaction and aborted transactions.
Pending transactions block advancement. An idle frame has `record: null`
and preserves the cursor. The server waits 500 ms after each idle frame.
It reads on body demand and limits subsequent reads to 60 seconds after the
initial frame. Disconnecting drops pending session work.

Before streaming, errors use the normal HTTP route envelope. After headers,
a lost barrier, changed route, expired session or read failure interrupts the
body. Clients reject incomplete lines, premature EOF and extra bytes. Resume
from the last processed cursor as described in the
[SDK guide](REGIONAL_STREAM_SDK.md#follow-compatibility).

Every Stream discovery response includes the resource-wide partition contract:

```json
{
  "stream_partitioning": {
    "algorithm": "fnv1a64_utf8_mod_n_v1",
    "key_encoding": "utf8",
    "missing_key_fallback": "event_id",
    "shard_count": 3
  }
}
```

The algorithm is unsigned FNV-1a 64 over exact UTF-8 bytes modulo
`shard_count`. A nonempty event key is used; an empty or missing key falls back
to the event ID. The SDK keyed-append methods discover this object on shard 0,
select a target, and require the target route to retain the same resource
generation before sending a mutation. A mismatch sends no write and requires
fresh routing intent; an uncertain append is never silently remapped.

The path `{shard}` is the logical partition. The tablet command remains
physical partition 0 for byte and snapshot compatibility. Regional mutation
responses and receipts, batch record receipts, fetched records, group
observations, retention observations, and status externalize the logical shard
as `shard_index` and/or `partition`. See
[ADR-0024](adr/0024-stream-multishard-key-routing.md).

The versioned regional Queue application route follows the same discovery and
fencing boundary:

```text
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/queues/{name}/shards/{shard}
POST /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/queues/{name}/shards/{shard}/mutations
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/queues/{name}/shards/{shard}/{counts|dead-letters|redrives|advanced|dead-letter-forwards|status}
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/queues/{name}/shards/{shard}/mutations/{proposal_id}
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/queues/{name}/shards/{shard}/consumers/{consumer}/flow
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/queues/{name}/shards/{shard}/correlations/{correlation_id}
```

The strict mutation union covers ordinary/metadata enqueue, ordinary/session
credit acquire, session-lock renewal/release, defer/exact receive,
acknowledge, lease extension, release, Nack, Reject, redrive, and maintenance
for partition `0`. Counts, mutation lookup, histories, consumer flow, advanced
state, correlation, forwarding outbox, and status are linearizable SDK reads.
This adapter delegates to the same replicated Queue tablet and owns no queue
state or request translation.

The versioned regional Cache application route uses the same discovery and
fencing boundary:

```text
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}
POST /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}/mutations
POST /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}/multiplex
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}/mutations/{proposal_id}
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}/observations?key={key}
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}/changes
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}/backup
POST /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}/query
*    /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}/pubsub/{operation}
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/caches/{name}/shards/{shard}/status
```

The strict mutation union covers memory/cold set, conditional delete, version
or missing-at-revision CAS, signed increment, typed collection/advanced
transform, bounded atomic transaction, backup restore, lock
acquire/renew/release, and explicit maintenance for shard `0`. Multiplex
validates one to 128 unique correlation/idempotency pairs before independently
submitting them; results preserve request order and explicitly report
`atomic: false`. Observation, mutation lookup, changes, backup, typed query,
and status are linearizable SDK reads. Pub/Sub is a separate node-local,
node-affine, bounded at-most-once surface. The adapter delegates to the
replicated Cache tablet without translating values or owning state.

The versioned regional Event Bus application route uses the same discovery and
fencing boundary:

```text
GET  /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/buses/{name}/shards/{shard}
*    /v1/organizations/{org}/projects/{project}/environments/{environment}/namespaces/{namespace}/buses/{name}/shards/{shard}/{operation}
```

The adapter exposes subscription upsert/removal, publish, long-poll delivery
acquire/ack/fail/reject/redrive, delivery/archive maintenance, strict integration
operations/state, mutation lookup, archive replay, delivery query, and status
for shard `0`. Archive replay, delivery query, and integration state are read operations
POST reads: they require `data.read` and a linearizable barrier, not
`data.write`. Regional materialization enables the durable delivery outbox;
the adapter delegates to the replicated Event Bus tablet and owns no bus state.
Delivery-query records may include a read-only `destination` object after an
Epoch Queue/Stream attempt is acquired. It contains `kind`, `resource`,
`resource_generation`, `shard_index`, `tablet_id`, and `tablet_epoch`; every
64-bit value is a decimal JSON string. Public mutation requests cannot submit
or replace this internal binding.

### 12.1 Regional automatic maintenance

When the regional runtime is enabled, every materialized profile exposes a pure
earliest-deadline query. On each interval only the local current,
non-fail-stopped Raft leader may submit the corresponding existing maintenance
command. The command uses the exact due deadline as replicated applied time and
a deterministic idempotency identity; committed and pending proposals are not
resubmitted. Queue, Cache, and Event Bus include the prior profile index in the
identity so bounded work remaining at one deadline can continue safely.

The scheduler covers Stream age retention per shard, Stream consumer-session
expiry on shard 0, Queue scheduled/TTL/max-age/dedupe/lease transitions, Cache
value and lock expiry, and Event Bus in-flight delivery-lease plus archive
retention expiry. It does
not run on follower authority, mutate through reads, or depend on Go or an SDK.
The interval is configured by `EPOCH_REGIONAL_MAINTENANCE_INTERVAL_MS`, defaults
to 100, and must be 1–60,000. Explicit maintenance routes remain supported.
See [ADR-0027](adr/0027-regional-leader-maintenance.md).

### 12.2 Regional signed webhook worker

When `EPOCH_REGIONAL_WEBHOOK_SIGNING_KEYS_PATH` names a valid key file, each
regional node enables the signed-webhook scheduler. Only the current Bus tablet
leader acts. It selects the exact oldest due signed HTTP/webhook delivery,
commits and awaits that acquisition, performs the HTTPS request, then commits
acknowledgement, retryable failure, or terminal rejection with the lease token.
Topology exposes enablement, interval, examined tablets/leaders/subscriptions,
leases, outcomes, errors, and last pass time.

The worker sends CloudEvents 1.0 binary-mode headers plus the signed replay
identity. It requires public HTTPS, re-resolves and pins DNS answers, rejects
mixed/special addresses, follows no redirects, ignores ambient proxies, and
caps the request by the replicated lease. Explicit HTTP is restricted to
loopback development. Go, Java, and Python provide exact-body verification
helpers. See [ADR-0030](adr/0030-leader-owned-signed-webhook-delivery.md) and
[Regional Event Bus SDK](REGIONAL_EVENT_BUS_SDK.md).

### 12.3 Regional Epoch Queue/Stream target worker

Every regional node runs the Epoch-target scheduler. Only the current source
Bus tablet leader selects the oldest due Queue/Stream delivery. It resolves the
destination in the same organization/project/environment/namespace, chooses
Queue shard `0` or the versioned Stream key shard, and commits an exact source
lease containing the destination generation/tablet fence. It forwards a
deterministic enqueue/append proposal to the destination group's known leader,
waits for the exact committed target receipt, then acknowledges the source.

The target proposal identity is stable across Bus attempts and includes the
source Bus incarnation, delivery ID, and destination incarnation. Therefore an
unknown source-settlement outcome does not duplicate a record in that pinned
target. The two commits are deliberately not advertised as one atomic
cross-tablet transaction. An unmaterialized unbound target remains pending;
unavailability after binding follows the subscription retry policy. Configure
the 1–60,000 ms scan with
`EPOCH_REGIONAL_EPOCH_TARGET_DELIVERY_INTERVAL_MS` (default `100`). Topology
publishes the counters above. See
[ADR-0031](adr/0031-leader-owned-epoch-target-delivery.md).

### 12.4 Regional managed target worker

Every regional node runs the managed-target scheduler; only the current source
Bus leader acts. It covers API destinations, deterministic healthy endpoint-
pool routes, active function resources, and active target/bidirectional
connectors. The worker commits and awaits an exact lease before I/O, emits
CloudEvents 1.0 binary or structured JSON plus a stable `idempotency-key`, then
commits acknowledgement, retry, or terminal rejection.

API-key/OAuth references and function/connector API-key/bearer/OAuth secrets
resolve from a strict, bounded startup file named by
`EPOCH_REGIONAL_MANAGED_TARGET_SECRETS_PATH`. URLs and OAuth token endpoints
reuse public-only DNS validation/address pinning, disabled redirects/proxies,
and lease-capped timeouts; function/connector hosts must match their replicated
allowlist. Actual endpoint egress failure commits an unhealthy observation.
Connector success commits its batch outcome/checkpoint before source
settlement. Topology exposes delivery, retry/dead-letter, failover, checkpoint,
and error counters. See
[ADR-0037](adr/0037-event-integration-platform.md).

### 12.5 Regional source connector worker

Every regional node evaluates source/bidirectional connectors, but only the
current source Bus leader performs external I/O. A small adapter boundary
normalizes HTTP/CloudEvents, immutable object storage, PostgreSQL logical
replication, MySQL row binlogs, and Kafka records into one bounded source batch.
HTTP sends `Epoch-Connector-Position` and requires a strict 204 or a bounded
200 response. Object storage checkpoints key plus immutable version evidence;
PostgreSQL checkpoints a committed LSN; MySQL checkpoints the complete
transaction's binlog filename/position; Kafka checkpoints the next offset for
each assigned topic/partition.

Each connector/batch/index record gets a stable proposal identity. Every
applied or error-routed result commits before the connector batch and cursor;
therefore crash-before-checkpoint replay resolves existing records rather than
appending duplicates. PostgreSQL applied-LSN feedback and Kafka group-offset
commit occur only after that Epoch checkpoint. Leadership loss, connector
pause/deletion, or route loss closes stateful replication/consumer sessions.
Topology publishes source passes, batches, records, checkpoints, errors, and
the bounded last error. See [Source connectors](SOURCE_CONNECTORS.md),
[ADR-0039](adr/0039-alpha-exit-beta-readiness.md), and
[ADR-0040](adr/0040-initial-source-adapter-checkpoint-coupling.md).

### 12.6 Regional automatic consensus checkpoints

Every regional node evaluates catalog plus all local profile groups on a
configured interval. Every healthy voter may checkpoint its own recovery
layout once applied growth reaches the configured nonzero threshold. The
eligibility check and checkpoint execute as one actor command; pending Raft
`Ready` work skips the tick. This path reuses EPSN v2 capture, durable EPRS
replacement, Raft-prefix compaction, and native restore without proposing a
business-state mutation.

`EPOCH_REGIONAL_CHECKPOINT_INTERVAL_MS` defaults to 1,000 and accepts
1–600,000. `EPOCH_REGIONAL_CHECKPOINT_MIN_APPLIED_ENTRIES` defaults to 1,024.
This local maintenance route is not itself a cluster-wide downloadable backup
or PITR contract. The separate semantic regional artifact below composes these
native state images through quorum barriers.
See [ADR-0028](adr/0028-automatic-regional-consensus-checkpoints.md).

### 12.7 Regional semantic backup and fresh-cluster restore

`POST /v1/admin/backups` requires the cluster-scoped `backup.create` action and
is served only by the current Catalog leader. A follower returns retryable HTTP
409 `backup_coordinator_not_leader`; the caller may try another configured
node. HTTP 201 returns one canonical JSON artifact bounded to 128 MiB.

The coordinator first completes a Catalog `ReadIndex` barrier and exports its
canonical consensus checkpoint. It derives the exact resource/tablet inventory
from that captured Catalog image—not from a concurrent live read—and asks the
current leader of every declared group for its own barriered checkpoint over
the configured peer mTLS client. Tablet leaders may be distributed across
different physical nodes. A missing, stale, unavailable, noncanonical, or
identity-mismatched group fails the entire capture.

The format carries:

- format and Epoch versions, capture time, coordinator, and manifest SHA-256;
- the Catalog group followed by every tablet group in stable group-ID order;
- group/epoch, quorum read/applied indexes, committed membership, resource and
  placement identity, application format/version/digest, and canonical
  consensus restore checkpoint; and
- independent payload digests plus one canonical manifest digest.

`epoch-backup capture` validates that artifact, encrypts it as `EPBKAE01` with
AES-256-GCM, publishes without overwrite, applies bounded retention, and emits
a strict Job receipt. `epoch-backup decrypt` authenticates both the envelope
and semantic manifest before publishing plaintext without overwrite. Node
startup accepts `EPOCH_REGIONAL_RESTORE_PATH` only for a fresh regional
consensus directory, validates the complete Catalog/tablet inventory before
mutation, restores only groups assigned to that physical node, and rejects a
second restore over existing state. This is a complete semantic snapshot, not
cross-tablet transactional time or log-based point-in-time replay. See
[Regional backup and restore](REGIONAL_BACKUP_RESTORE.md) and
[ADR-0039](adr/0039-alpha-exit-beta-readiness.md).

### 12.8 Internal maintenance and guarded upgrade

The peer mTLS router exposes two operator-only maintenance operations; neither
is mounted on the public regional router:

```text
GET  /internal/v1/maintenance/groups
POST /internal/v1/maintenance/groups/{group_id}/leadership
```

Inventory returns the physical `node_id` and a group-ID-sorted vector. Each
group carries its group/epoch, role, leader, term, commit/applied/checkpoint
indexes, fail-stop flag, complete committed membership, and leader-only peer
replication progress. Unknown JSON fields fail decoding. All identifiers and
indexes are native unsigned integers on this internal machine contract, not a
browser API.

Leadership transfer requires exactly `group_epoch`, `expected_term`, and
`target_node_id`. Registry lookup fences the epoch and the consensus actor
compares the term atomically before invoking Raft transfer. The accepted HTTP
202 receipt repeats every fence and target. A follower, stale term/epoch,
unknown group, or invalid target fails without an accepted receipt.

`epoch-maintenance verify` collects a bounded canonical inventory from every
configured HTTPS authority and validates every group cluster-wide. It requires
stable identical three/five-voter membership, exactly one leader and term view,
all-voter apply/catch-up evidence, no pending snapshot, and no fail-stop.
`drain` additionally moves every group led by the selected node to a caught-up
active voter and succeeds only after a later inventory proves the node leads
nothing. The operator accepts the Job only when its strict termination receipt
names the exact operation/target and all physical node IDs.

The custom-resource upgrade phases, StatefulSet partition semantics, timeout,
failure, retry, and rollback rules are specified in
[Guarded data-plane upgrades](GUARDED_UPGRADES.md).

Catalog mutations require a bounded `request_token`, expected generation,
shard count, and an explicit three- or five-voter placement selected from the
configured physical node capacity. The exact token and semantic request replay
their committed result; token rebinding conflicts.
Delete commits a monotonic tombstone, so recreation never reuses prior
tablet/group identities. Discovery returns the local node/role, observed
leader, term, resource generation, tablet/group IDs, and tablet epoch. Every
64-bit JSON value is a decimal string.

Data dispatch is local and never silently forwards. It requires exact
`x-epoch-resource-generation` and `x-epoch-tablet-epoch` headers, validates the
materialized profile, and rejects stale fences before invoking the typed tablet
router. Mutations require the current leader. Reads default to a safe
quorum-confirmed Raft `ReadIndex` on the current leader and complete only after
the local typed profile applies through that index. Event Bus archive replay
and delivery-query POSTs are semantic reads and require `data.read`.

A caller may explicitly send
`x-epoch-read-consistency: local_stale` to bypass the barrier and read the local
profile. Epoch never silently downgrades the default. Successful linearizable
responses return:

```text
x-epoch-read-consistency: linearizable
x-epoch-read-index: <decimal Raft index>
```

The JSON body also reports `read_consistency`, `linearizable_read_barrier`,
`read_barrier_term`, `read_barrier_index`, and
`read_barrier_applied_index`. A bounded wait defaults to 2,000 ms and is set by
`EPOCH_REGIONAL_READ_BARRIER_TIMEOUT_MS` from 1 through 60,000 ms; quorum timeout is retryable HTTP 503
`read_barrier_timeout`. A follower or term race returns the existing retryable
leader-routing conflict. Direct profile routes remain explicitly
`local_profile_applied_stale_capable`.

Regional Stream, Queue, Cache, and Event Bus SDKs configure one or more Rust endpoints and discover a complete
`accepts_writes: true` route before every operation. They copy the exact
generation/tablet epoch, use the discovered term for mutations, and request
`linearizable` for profile reads. Stream append/checkpoint and every Queue,
Cache, and Event Bus mutation require a caller-owned idempotency key. Event Bus
settlement also carries the exact opaque lease token returned by acquisition.
Retryable transport, leader, route-fence, route, or barrier outcomes permit at
most one rediscovery, always with the same key. A route fence is identified by
the regional error envelope's explicit top-level `retryable: true`; an
application-level `409 fenced`, including a stale Stream consumer member or
generation, returns immediately. Definitive validation, authorization,
idempotency, or committed business outcomes also return immediately.

Stream keyed append adds one resource-wide discovery step. Once it selects a
shard, bounded rediscovery is pinned to that shard and the originally observed
resource generation. This is generation-safe key routing, not online
partition expansion.

See [ADR-0017](adr/0017-regional-stream-v1-and-sdk-routing.md),
[ADR-0018](adr/0018-regional-queue-v1-and-sdk-routing.md),
[ADR-0019](adr/0019-regional-cache-v1-and-sdk-routing.md),
[ADR-0020](adr/0020-regional-event-bus-v1-and-sdk-routing.md),
[ADR-0024](adr/0024-stream-multishard-key-routing.md),
[Regional Stream SDK](REGIONAL_STREAM_SDK.md), and
[Regional Queue SDK](REGIONAL_QUEUE_SDK.md), and
[Regional Cache SDK](REGIONAL_CACHE_SDK.md), and
[Regional Event Bus SDK](REGIONAL_EVENT_BUS_SDK.md).

The fence and consistency headers are included in the node's exact-origin CORS
allowlist. Regional HTTP is bootstrap-authenticated and action-authorized. The
supported Kubernetes deployment additionally requires public TLS plus
peer/control mTLS, strict trust roots, and hostname verification. Plaintext
remains an explicit local-development mode; OIDC, credential expiry/revocation,
certificate issuance, and production security certification remain open.

When explicitly enabled, a separate internal listener exposes the experimental
fixed-voter consensus probe:

- `POST /internal/v1/consensus/messages` accepts only bounded Epoch peer frames
  with `application/octet-stream`;
- `GET /experimental/v1/consensus/status` reports the local role, leader, term,
  commit/applied/checkpoint/retained-first indexes, cumulative per-peer
  queue/delivery/drop evidence, and explicit non-production capability fields;
- `POST /experimental/v1/consensus/checkpoints` creates an fsync-backed local
  consensus checkpoint and reports its index, term, proposal count, encoded
  bytes, and logical-compaction semantics;
- `POST /experimental/v1/consensus/proposals` proposes opaque diagnostic bytes
  with a caller-supplied proposal ID and expected term; and
- `GET /experimental/v1/consensus/proposals/{proposal_id}` distinguishes a
  local `unknown`, `pending`, or `committed` observation.

These routes have no CORS or public SDK commitment. In managed regional mode
the internal peer listener inherits required mTLS; the explicitly enabled
standalone diagnostic probe remains plaintext development-only. The routes do
not change the standalone API's receipt or durability contract. See
[Experimental Consensus Probe](CONSENSUS_PROBE.md).

When `EPOCH_EXPERIMENTAL_STREAM_TABLET_ENABLED=true`, opaque proposal routes are
not mounted on that group. The listener instead exposes:

- `GET /experimental/v1/tablets/stream/status` for local Raft positions and the
  last unique typed mutation index applied to the profile;
- `POST /experimental/v1/tablets/stream/records` for a typed partition-0 append
  with `idempotency_key` and `expected_term`; unknown top-level or nested
  envelope fields are rejected;
- `POST /experimental/v1/tablets/stream/records/batches` for one atomic
  partition-0 batch carrying canonical record JSON in a declared `none`, gzip,
  LZ4-frame, Snappy-framed, or Zstd-frame base64 payload;
- `GET /experimental/v1/tablets/stream/records` for explicitly stale-capable
  local committed reads;
- `PUT /experimental/v1/tablets/stream/groups/{group}/offsets` for a
  generation-fenced checkpoint commit or explicit reset;
- `GET /experimental/v1/tablets/stream/groups/{group}/lag` for owner,
  generation, retained range, next offset, end offset, and lag;
- `GET /experimental/v1/tablets/stream/groups/{group}/records` for bounded
  replay beginning at the durable next offset;
- `PUT /experimental/v1/tablets/stream/retention` for complete count, byte, and
  age policy replacement plus immediate enforcement;
- `POST /experimental/v1/tablets/stream/retention/maintenance` for committed
  idle age enforcement at an explicit time;
- `GET /experimental/v1/tablets/stream/retention` for the current policy,
  retained boundary, canonical bytes, and monotonic time watermark; and
- `GET /experimental/v1/tablets/stream/mutations/{proposal_id}` for unknown,
  pending, or committed outcome resolution.

JSON syntax, media-type, body-limit, and schema extraction failures use the
same structured `invalid_request` error envelope and are definitely not
committed. Status samples the profile before requesting the actor's consensus
snapshot and rejects an inconsistent result, so `last_profile_mutation_index`
never exceeds `consensus_applied_index` in one document.

The typed receipt separates Raft commit index from Stream offset and reports
`write_evidence: fixed_voter_majority_persisted` with
`durable_voter_acks: 2` only after a fixed three-voter majority is durably
committed and the local tablet has applied the command. This is bounded
trusted-topology evidence, not a claim against spoofed peers and not the PRD's
placement-aware `quorum_durable` profile.
All 64-bit identities, positions, and envelope timestamps are exact decimal
strings in typed JSON. The append endpoint accepts decimal strings for
`expected_term`, `time_ms`, `deliver_at_ms`, and `ttl_ms`. Proposal IDs use the
same representation in the mutation-status URL.
A batch request supplies `compression`, `record_count`,
`uncompressed_bytes`, `compressed_bytes`, and `payload_base64`. The expanded
document is a canonical JSON array of strict
`{"client_sequence":u32,"envelope":EventEnvelope}` records with unique
sequences. The hard limits are 1–1,000 records, 360 KiB compressed, and 4 MiB
expanded; Zstd's window is capped at 8 MiB. Canonical base64/JSON, exact
declared metadata, every envelope, and all bounds are validated before
proposal and on voter decode. A successful receipt adds `batch` evidence with
the codec/sizes/count and one decimal offset/disposition per client sequence.
The entire cloned transition becomes visible together. Regional Go, Java, and
Python SDKs expose this exact atomic route as
`AppendBatch`/`appendBatch`/`append_batch`. Their typed frame constructors
derive canonical standard base64 and compressed size from exact bytes, enforce
the shared hard bounds before network I/O, and preserve the whole frame plus
idempotency key across bounded rediscovery. Built-in canonical encoding covers
`none` and gzip; caller-supplied standard LZ4, Snappy, and Zstd frames use the
same route and remain authoritatively decoded by Rust. This is not yet the
stable non-atomic bidirectional `Produce` API, automatic batching, or codec
negotiation. See [ADR-0026](adr/0026-regional-stream-batch-sdks.md).
A consumer-group mutation supplies `member_id`, `group_generation`, partition
zero, `next_offset`, and `commit` or `reset`. The first owner uses generation
one. The active member may repeat its generation, exactly the next generation
may replace the owner, and stale, skipped, or same-generation/different-member
requests are typed committed rejections. Commit is monotonic; reset alone may
rewind within the retained range. Group/member identifiers are at most 256
bytes and a tablet retains at most 10,000 groups. Receipt and read positions
are decimal strings. Command v3 applies and recovers this state from the same
EPRS history as v1/v2 records without changing their golden bytes or digest
transitions. The generic regional router maps these operations under
`data/groups/{group}/...`; regional reads use the normal safe ReadIndex default.
This v3 state is durable per-shard checkpoint/fencing evidence; its owner fence
remains separate from coordinated membership and is not an atomic revoke,
assignment-plus-offset handoff, or transactional offset promise.
A separate canonical v5 consumer-session command is coordinated on logical
shard 0. Its direct and regional suffixes are:

```text
POST   /groups/{group}/sessions
GET    /groups/{group}/sessions
PUT    /groups/{group}/sessions/{member}/heartbeat
DELETE /groups/{group}/sessions/{member}
POST   /groups/{group}/sessions/maintenance
```

Join captures the resource shard count and a 1,000–300,000 ms timeout.
Heartbeat and leave require the current decimal membership generation. Members
are sorted lexically and shard `s` is assigned to member
`s mod member_count`. Every committed command advances a monotonic logical-time
watermark, expires `deadline <= watermark` inclusively, and increments the
generation once if membership changed. An expiry may commit even when the
requested heartbeat is then rejected as unknown or stale, so callers inspect
the receipt's `outcome`, `rejection`, `expired_members`, generation, and
complete member plan. GET uses the regional leader ReadIndex barrier.
Deadline arithmetic is checked; overflow is a committed `deadline_overflow`
rejection with no partial member update or phantom group.

Session command v5 and native Stream snapshot v2 preserve v1–v4 command bytes
and accept legacy snapshot v1 with an empty session map. This coordinator
assigns logical shards but does not atomically replace each shard's independent
v3 checkpoint-owner generation. Regional leader-owned deadline maintenance now
expires idle members; cooperative revoke and a persistent bidirectional push
transport remain open. Bounded push/dedicated HTTP long poll and same-tablet
transactional offset commit are state-service contracts. See
[ADR-0025](adr/0025-stream-consumer-sessions.md).

Canonical Stream command v6 adds an offset-preserving per-shard claim:

```text
PUT /groups/{group}/claim
GET /groups/{group}/claimed-records?member_id={member}&group_generation={generation}&limit={1..1000}
```

The claim body carries `idempotency_key`, discovered `expected_term`,
`member_id`, positive decimal `group_generation`, and physical `partition: 0`.
An unowned checkpoint accepts generation 1; an existing checkpoint accepts its
current or exactly next generation. A successful claim returns `mode: claim`,
unchanged `previous_offset`/`committed_offset`, and
`session_fenced: true`. Lower, skipped, and conflicting claims are committed
typed rejections. Snapshot v3 persists the fence and still decodes legitimate
v1/v2 images.

Claimed fetch is a linearizable bounded pull. It validates the exact stored
member/generation and reads its checkpoint plus records under one profile read
guard. A mismatch returns `409 fenced` and
`outcome_certainty: definite_not_committed`; an unavailable profile remains
`503 profile_unavailable`. Once claimed, a higher-generation commit/reset is a
`session_claim_required` rejection until that generation is claimed.

First-party SDK resource helpers pin the shard-zero resource generation, read
the coordinator and every assigned checkpoint, plan at most 4,096 monotonic
claim transitions before writing, use deterministic per-shard/per-generation
idempotency keys, and re-read shard zero afterward. Partial claims preserve
offsets and do not prove assignment. Low-level claims use namespace
`data.write`; claimed reads use `data.read`. Bootstrap authorization is not yet
member-bound. See
[ADR-0029](adr/0029-stream-session-fenced-consumption.md).

Canonical Stream command v7 added a strict `state` mutation union for
idempotent producer append; begin/append/commit/abort transaction; compaction;
tiering; manual capture; automatic capture configuration/maintenance; and
cross-cluster replication ingress. All unsigned 64-bit values serialize as
decimal strings. State receipts are part of the ordinary proposal lookup,
digest, exact replay, and snapshot registry.

```text
POST /state
GET  /records?offset={u64}&limit={1..1000}&isolation={read_committed|read_uncommitted}
GET  /records/consume?...&mode={push|dedicated}&wait_ms={1..30000}
GET  /transactions/{transaction_id}
GET  /tier/objects
GET  /captures/{capture_id}
GET  /capture-schedules/{schedule_id}
GET  /partitions/advice?target_records_per_partition={u64}&target_bytes_per_partition={u64}
```

Producer sequences are contiguous and exact retries return their original
positions. One transaction contains at most 128 same-tablet records and may
atomically commit one local consumer offset. Tier objects cover at most 1,024
non-pending records per command, retain canonical bytes plus SHA-256, and are
merged transparently during fetch. Capture intervals are 1,000 through
2,678,400,000 ms; only the current leader proposes a due automatic capture,
and pending transactions stop its checkpoint boundary. Replication batches
contain 1–128 contiguous source records and reject a traversed path containing
the local cluster. See [ADR-0035](adr/0035-stream-state-services.md).

Command v8 adds atomic idempotent producer batches used by the Kafka gateway.
One command carries a producer ID, epoch, base sequence, partition, and 1–128
envelopes; the sequence span advances by the number of records. Exact retries
return the original offsets and conflicting input, gaps, or stale epochs are
rejected without a partial append. Version-7 state-command history remains
decodable, but the new batch action requires version 8.

State-dependent business failures are committed outcomes, not actor failures.
They return ordinary committed HTTP `201` responses (or `200` on exact replay)
with `receipt.result.kind=rejected` and one of `already_exists`, `not_found`,
`invalid_argument`, `conflict`, `fenced`, `capacity`, or `unavailable`. The
rejection is digested, retained for exact proposal replay, restored from the
tablet snapshot, and leaves the ordered log and state-services value unchanged.

A bounded unresolved wait returns `202`, preserving local `unknown` versus
`pending` state while keeping outcome certainty unknown. Exact retries return
the original offset; changed input under the same key is a conflict, and every
notification/lookup is checked against that semantic input before a receipt is
returned. `not_leader`, `stale_term`, and idempotency-conflict errors have
unknown global outcome certainty. Startup replays the full committed proposal
history before the typed status route becomes ready. A live deterministic apply
failure drains both listeners and exits the process. See
[Experimental Stream Tablet](STREAM_TABLET.md) and
[ADR-0015](adr/0015-stream-batch-compression.md), plus consumer checkpoints in
[ADR-0016](adr/0016-stream-consumer-group-checkpoints.md).

When `EPOCH_EXPERIMENTAL_QUEUE_TABLET_ENABLED=true`, the same internal listener
instead mounts a Queue profile and does not mount opaque or Stream routes:

- `POST /experimental/v1/tablets/queue/mutations` submits one strict
  `enqueue`, `acquire`, `acknowledge`, `extend_lease`, `release`, `nack`,
  `reject`, `redrive`, `maintain`, `renew_session_lock`,
  `release_session_lock`, `defer`, or `receive_deferred` operation;
- `GET /experimental/v1/tablets/queue/mutations/{proposal_id}` resolves local
  `unknown`, `pending`, or `committed` state;
- `GET /experimental/v1/tablets/queue/status` reports consensus/profile
  positions, server-applied time, counts, and the complete state digest; and
- `GET /experimental/v1/tablets/queue/counts`, `/dead-letters`, and `/redrives`
  expose explicitly local, stale-capable reads that never advance time; and
- `GET /experimental/v1/tablets/queue/consumers/{consumer}/flow` reports the
  applied consumer epoch and current live-lease count; and
- `GET /experimental/v1/tablets/queue/advanced`,
  `/correlations/{correlation_id}`, and `/dead-letter-forwards` expose durable
  capacity/expiry/session/breaker, request/reply, and outbox state.

Every mutation requires a scoped idempotency key and expected term. The leader
assigns `applied_at_ms = max(wall clock, last profile-applied time)`; clients
cannot supply it. In committed log order, every voter then derives the effective
time as `max(command.applied_at_ms, prior effective time)`. This also covers a
higher-time pending entry retained across failover before a lower-clock leader's
command. HTTP accepts 64-bit inputs as numbers or decimal strings and
serializes all 64-bit output as decimal strings. Exact semantic retries ignore
only expected term and the original server time, return the stored result with
`replayed`, and cannot silently rebind changed input. Committed business
rejections remain committed outcomes. Lease tokens bind tablet/epoch,
partition, committed leader term, consumer epoch/identity, message, generation,
and deadline. An `acquire` that supplies `max_in_flight` treats `max_messages`
as request credit and grants at most the unused per-consumer window. Its receipt
returns before/after/remaining capacity evidence. Legacy acquires remain
canonical command v1; only the additive flow-controlled operation uses v2.
Immutable DLQ/redrive history survives EPRS replay. The regional
`.../data/consumers/{consumer}/flow` wrapper defaults to a leader ReadIndex like
every other regional GET. See
[Experimental Replicated Queue Tablet](QUEUE_TABLET.md) and
[ADR-0014](adr/0014-queue-consumer-credit.md).

The mutually exclusive Cache mode mounts a canonical single-shard Cache tablet
on that same internal listener:

- `POST /experimental/v1/tablets/cache/mutations` submits one strict
  Set/Delete/CAS/Increment/Transform/Transaction/Restore/lock/Maintain operation with an
  idempotency key and expected current term;
- `POST /experimental/v1/tablets/cache/multiplex` validates and submits one to
  128 independently committed, request-correlated mutations;
- `GET /experimental/v1/tablets/cache/mutations/{proposal_id}` resolves local
  unknown, pending, or committed state without applying a missed command;
- `GET /experimental/v1/tablets/cache/observations?key=...` returns a pure,
  explicitly local and stale-capable observation;
- `GET /experimental/v1/tablets/cache/changes` reads the replicated bounded
  change cursor;
- `GET /experimental/v1/tablets/cache/backup` exports a canonical bounded
  backup and PITR window;
- `POST /experimental/v1/tablets/cache/query` performs a typed advanced read;
- `/experimental/v1/tablets/cache/pubsub/...` owns node-local subscribe,
  publish, poll, and delete behavior; and
- `GET /experimental/v1/tablets/cache/status` reports consensus/profile
  positions, requested/achieved durability, retained memory/cold bytes, cold
  read observations, active locks, revisions, and recovery/state digests.

The API accepts 64-bit counter and metadata inputs as JSON numbers or decimal
strings and serializes every signed or unsigned 64-bit output as a decimal
string. It rejects unknown fields and duplicate collection members/keys before
proposal, records deterministic business rejections as committed outcomes,
replays exact semantic retries, and assigns committed-order effective time on
the server. This direct internal route has no linearizable read barrier or
public gRPC commitment. The versioned regional wrapper described above supplies
the leader barrier, scoped authorization, and repository-local SDK contract. See
[Experimental Replicated Cache Tablet](CACHE_TABLET.md).

The mutually exclusive Event Bus mode mounts a canonical single-partition
ingress/outbox tablet on the internal listener:

- `POST /experimental/v1/tablets/bus/mutations` submits a strict
  `upsert_subscription`, `remove_subscription`, `publish`,
  `acquire_deliveries`, `acknowledge_delivery`, `fail_delivery`,
  `reject_delivery`, `redrive_delivery`, `maintain_deliveries`,
  `maintain_archive`, or `apply_integration` operation;
- `GET /experimental/v1/tablets/bus/mutations/{proposal_id}` resolves local
  unknown, pending, or committed state;
- `GET /experimental/v1/tablets/bus/status` reports consensus/profile
  positions, route/archive counters, complete recovery/state digests, and
  explicit target-delivery non-claims; and
- `POST /experimental/v1/tablets/bus/archive/replay` performs bounded inclusive
  time-range and optional filtered replay against local applied archive state;
  and
- `POST /experimental/v1/tablets/bus/deliveries/query` returns a bounded,
  explicitly local and stale-capable view of delivery state and attempt
  history; and
- `GET /experimental/v1/tablets/bus/integration/state` returns the complete
  explicitly local and stale-capable integration registry image; and
- `POST /experimental/v1/tablets/bus/schema/validate` compiles no new state and
  performs explicit producer or broker validation against the local applied
  registry. The authenticated regional wrapper requires a leader ReadIndex
  barrier for this route.

The same strict idempotency, server-owned non-regressing time, browser-safe
64-bit JSON, majority-before-success, recovery-before-readiness, and fail-stop
rules apply. A publish receipt includes the route-plan version, ingress
position, delivery count, and SHA-256 digest of the transformed ordered
delivery plan. Every match also creates a stable per-subscription record with
captured timeout/max-in-flight/retry/rate/dead-letter policy. Acquires are
fenced by leader term and dispatcher epoch; ack, failure, retry, timeout/archive
maintenance, retention, redrive, schemas, enrichment, MQTT, catalog,
endpoints, functions, and connector checkpoints are replicated and recovered.
Avro, JSON Schema, and self-contained Protobuf definitions are compiler-backed;
registrations and compatibility failures do not change registry state. JSON
Schema external references and Protobuf imports are rejected to prohibit
validation-time file or network I/O. Broker policy rejection is a deterministic
committed publish outcome, while the explicit producer path is read-only.
The tablet-local status reports `durable_target_outbox: true`; topology reports
the signed, Epoch, and managed executors. Regional workers execute signed
HTTP/webhook, Epoch Queue/Stream, API, endpoint-pool, function, and connector
records outside the tablet; pull and unsigned legacy HTTP delivery remain
external. A dispatcher acknowledgement is not proof
of an arbitrary external business side effect. See
[Experimental Replicated Event Bus Tablet](BUS_TABLET.md).

The earlier isolated profile prototypes are not the final tablet service, but
their original missing-feature list no longer describes the current regional
runtime. Regional groups now have profile-native snapshots and physical EPRS
reclamation, replicated retention, learner-first membership replacement,
topology-aware placement and serialized repair/rebalance. Configured TLS/mTLS,
bootstrap authorization, and offline pinned Ed25519 OIDC verification are
implemented; discovery/JWKS refresh, certificate lifecycle, replicated policy,
and production security certification remain open. See
[regional runtime](REGIONAL_RUNTIME.md) and [security](SECURITY.md) for the
current boundaries and evidence.

Regional Stream, Queue, Cache, and Event Bus v1 routes and repository-local
Go/Java/Python clients remain versioned application slices. Stream includes
bounded atomic batch frames and coordinated session/claim primitives; Cache
includes the complete non-deferred lifecycle. Stable native data gRPC,
persistent/cooperative SDK streaming, automatic client batching, generated
per-field response models, and package releases remain open. Python's separate
response-shape and whole-package typing candidate does not close those gaps.
The standalone engine journal remains a separate single-node source of truth
and is never used by a replicated tablet.

The `epoch.v1` Protobuf source defines common resource/envelope types and the
versioned `RegionalAdminService`; Buf generation is configured for Go. With
the replicated Catalog registry, `epoch-control` implements all seven methods:
`ApplyResource`, `GetResource`, `ListResources`, `DeleteResource`,
`BatchApplyResources`, `GetOperation`, and `WatchResourceChanges` on gRPC port
8081. Its health/registry/browser BFF uses HTTP port 8080. The local legacy
registry supports the original CRUD subset and explicitly rejects the three
replicated-only operations; it does not simulate their durability or watch
contracts. Management acceptance and readiness, exact token/OCC presence,
operation authorization, and scanned watch cursors are specified in section 6
and [control-HA certification](CONTROL_HA_CERTIFICATION.md). This is not the
full native data gRPC API. Rust port 7600 remains reserved for that future
service.

The separate Go/Java/Python `ManagementClient` candidate covers all seven generated
methods with explicit TLS/mTLS trust, exact presence-aware failover, typed
response validation, and acknowledged scanned-cursor watches. Local tests run
the actual generated wire methods over mutual TLS; all Python calls also run
against a Go TLS-1.3-only server. Java uses pinned generated messages with raw
unsigned-64-bit `long` values, immutable receipts, and JDK TLS 1.3-only channels;
its Go fixture also proves client-side TLS 1.2 refusal. Python gRPC pins explicit CA/client trust but
does not independently enforce a TLS minimum, so Epoch's server policy remains
required. Exact Go/Java/Python compiled/typed examples are embedded in candidate
Pages. Public-SDK Catalog fault evidence and protected
delivery remain open; see the
[management candidate guide](MANAGEMENT_SDK.md).

OIDC discovery/JWKS refresh, typed `google.rpc.Status` details,
general native data-path mutation-status lookup, native bidirectional streaming and
connection-scoped credit, a stable Rust gRPC regional administration
implementation, long-running operations,
complete first-party management SDK parity, full Go/Java/Python generated SDK parity,
and native compatibility negotiation
remain unimplemented. A separate Rust compatibility gateway exposes the exact
RESP2/RESP3, Kafka, and AMQP 0-9-1 subsets in the public compatibility matrix
through authenticated, fenced regional Cache, Stream, and Queue operations. Its
classic Kafka group state and bounded static identities are replicated by
Stream. Redis `MSET`/`MSETNX` use one revision-fenced Cache transaction. Its
supported `MULTI`/`EXEC` set uses the same bounded atomic boundary; Pub/Sub is
node-local while Streams records and group state are durable native
Stream/Cache state. Kafka non-transactional idempotent Produce uses a
sequence-fenced state-command-v8 batch. Durable AMQP direct/fanout/topic/headers
exchange, binding, and dead-letter declarations live in a configured replicated
Cache; a default or named DLX must resolve to the Queue's native dead-letter
target and forwarding remains replicated Queue state with bounded `x-death`
history. The experimental Stream,
Queue, Cache, and Event Bus tablets expose only the mutation/read surfaces
described above. Typed Go, Java, and Python clients cover both provisional
standalone routes and the versioned regional Stream, Queue, Cache, and Event Bus
routes. All three use injectable transport boundaries; standalone restart
quickstarts and regional failover/reopen campaigns execute in CI.

The implemented observability boundary is intentionally separate from the
product data API. `epoch-node` serves internal `/metrics`, `/healthz`, and
`/v1/diagnostics/latency` on its configured metrics listener. `epoch-control`
serves internal `/metrics` and exposes authenticated
`GET /v1/observability/latency` for exact-tenant diagnostic access. The latter
accepts organization, project, environment, namespace, and a closed profile;
it returns measured dominant stage, p99, sample count, source, and a bounded
recommendation, or `not_found` when no sample exists. It never returns internal
node URLs. `epoch-compat` serves internal `/metrics`. These endpoints are not a
substitute for stable generated native telemetry APIs. See
[Observability](OBSERVABILITY.md).

Node browser calls use exact origins from `EPOCH_ALLOWED_ORIGINS`; Go BFF calls
use `EPOCH_CONTROL_ALLOWED_ORIGINS`. Requests without an `Origin` header remain
available to native clients. The Go control registry uses Rust Catalog
consensus and its health response names `catalog_consensus_v1` with durable
registry state. `EPOCH_CONTROL_INSTANCE_ID` is the stable lease identity;
`EPOCH_CONTROL_LEGACY_STATE_PATH` selects an optional former bbolt database for
one-time import only. The console has no compile-time credential: its operator
enters a bootstrap token that is kept only in browser session storage. The
current bootstrap policy, HTTP payloads, storage schema, and Rust error enum
remain provisional scaffolding that may change before any public compatibility
promise.

The Cache tablet installs a compatible native profile snapshot when available,
replays the retained EPRS tail before readiness, and separately supports a
bounded canonical user backup/PITR artifact. Its consensus checkpoint retains a
bounded retry suffix, but no public idempotency-retention window is advertised.
