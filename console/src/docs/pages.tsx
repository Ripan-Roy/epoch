import type { ReactNode } from "react";

import { CodeBlock, CodeTabs, type CodeSample } from "./CodeBlock";
import {
  automaticPlacementRepair,
  auditExport,
  backupRestoreSpec,
  backupStatus,
  consensusCheckpoint,
  epochTargetLanguageGuides,
  governanceInventory,
  goManagementExample,
  pythonManagementExample,
  javaManagementExample,
  guardedUpgradeSpec,
  guardedUpgradeStatus,
  identityPolicy,
  identityRequest,
  identityRuntime,
  kubernetesAlphaExitCampaign,
  kubernetesInstall,
  languageGuides,
  managementCli,
  managedTargetLanguageGuides,
  nodeRestart,
  nodeStart,
  observabilityDiagnostic,
  observabilityKubernetes,
  observabilityPromql,
  observabilityRuntime,
  regionalBusLanguageGuides,
  regionalBusResource,
  regionalCacheLanguageGuides,
  regionalCacheResource,
  regionalControl,
  regionalLanguageGuides,
  regionalManagedTargetConfiguration,
  regionalNodes,
  regionalQueueLanguageGuides,
  regionalQueueResource,
  regionalResource,
  regionalWebhookConfiguration,
  releaseArtifactVerification,
  repositoryDocsUrl,
  schemaLifecycleLanguageGuides,
  sdkSurface,
  signedWebhookLanguageGuides,
  soakCampaign,
  sourceConnectorContract,
  type LanguageId,
  type RegionalGuide,
  voterReplacementPlan,
  voterReplacementStatus,
} from "./content";

/* --------------------------------------------------------------------------
   Shared building blocks
   -------------------------------------------------------------------------- */

function Step({
  index,
  id,
  title,
  children,
}: {
  index: number;
  id: string;
  title: string;
  children: ReactNode;
}) {
  return (
    <section className="docs-step" id={id}>
      <h2>
        <span className="step-badge" aria-hidden="true">
          {index}
        </span>
        {title}
      </h2>
      {children}
    </section>
  );
}

function Topic({ id, title, children }: { id: string; title: string; children: ReactNode }) {
  return (
    <section className="docs-topic" id={id}>
      <h2>{title}</h2>
      {children}
    </section>
  );
}

function Note({ title, children }: { title: string; children: ReactNode }) {
  return (
    <aside className="docs-access-note">
      <strong>{title}</strong>
      <span>{children}</span>
    </aside>
  );
}

function ReferenceCard({
  eyebrow,
  title,
  description,
  href,
}: {
  eyebrow: string;
  title: string;
  description: string;
  href: string;
}) {
  return (
    <a className="reference-card" href={href} target="_blank" rel="noreferrer">
      <span>{eyebrow}</span>
      <strong>{title}</strong>
      <p>{description}</p>
      <em aria-hidden="true">Read on GitHub ↗</em>
    </a>
  );
}

function EvidenceCard({ label, claim, children }: { label: string; claim: string; children: ReactNode }) {
  return (
    <article>
      <span>{label}</span>
      <strong>{claim}</strong>
      <p>{children}</p>
    </article>
  );
}

function samplesFrom(
  pick: (guide: (typeof languageGuides)[number]) => string,
  filename: (guide: (typeof languageGuides)[number]) => string,
): CodeSample[] {
  return languageGuides.map((guide) => ({
    language: guide.id,
    filename: filename(guide),
    code: pick(guide),
  }));
}

function regionalSamples(
  guides: Record<LanguageId, RegionalGuide>,
  pick: (guide: RegionalGuide) => string,
  filename: (guide: RegionalGuide) => string,
): CodeSample[] {
  return (Object.keys(guides) as LanguageId[]).map((language) => ({
    language,
    filename: filename(guides[language]),
    code: pick(guides[language]),
  }));
}

/* --------------------------------------------------------------------------
   Overview
   -------------------------------------------------------------------------- */

export function OverviewBody() {
  return (
    <>
      <dl className="docs-specline" aria-label="Quickstart scope">
        <div>
          <dt>Time</dt>
          <dd>≈ 10 minutes</dd>
        </div>
        <div>
          <dt>Topology</dt>
          <dd>One local node</dd>
        </div>
        <div>
          <dt>Guarantee</dt>
          <dd>Local durable</dd>
        </div>
        <div>
          <dt>Outcome</dt>
          <dd>Restart evidence</dd>
        </div>
      </dl>

      <Note title="Private beta access">
        Running these examples requires access to the repository checkout. The SDK packages are not published
        to public registries yet; the exact reviewed source remains embedded in each guide.
      </Note>

      <Topic id="start-here" title="Start here">
        <div className="reference-grid">
          <a className="reference-card" href="#/docs/quickstart">
            <span>Guide</span>
            <strong>Quickstart</strong>
            <p>
              Create a durable Stream and Work Queue, move real events through both, then restart the process.
            </p>
            <em aria-hidden="true">10 minutes →</em>
          </a>
          <a className="reference-card" href="#/docs/restart">
            <span>Guide</span>
            <strong>Restart verification</strong>
            <p>Prove which records survived the restart, and which were never claimed to.</p>
            <em aria-hidden="true">5 minutes →</em>
          </a>
          <a className="reference-card" href="#/docs/guarantees">
            <span>Concept</span>
            <strong>Guarantees &amp; errors</strong>
            <p>What local durable covers, what it does not, and how to read a typed failure.</p>
            <em aria-hidden="true">Read →</em>
          </a>
          <a className="reference-card" href="#/docs/resource-governance">
            <span>Concept</span>
            <strong>Resource governance</strong>
            <p>Require ownership and classification, filter inventory, and explain cost drivers.</p>
            <em aria-hidden="true">Read →</em>
          </a>
          <a className="reference-card" href="#/docs/backup-restore">
            <span>Operations</span>
            <strong>Backup &amp; restore</strong>
            <p>Capture distributed semantic state, encrypt it, and restore a fresh regional cluster.</p>
            <em aria-hidden="true">Read →</em>
          </a>
          <a className="reference-card" href="#/docs/sdk-reference">
            <span>Reference</span>
            <strong>SDK reference</strong>
            <p>Every implemented operation with its Go, Java, and Python entry point.</p>
            <em aria-hidden="true">Read →</em>
          </a>
        </div>
      </Topic>

      <Topic id="regional-guides" title="Regional SDK guides">
        <p>
          The regional clients are separate from the standalone quickstart: they add authentication, leader
          discovery, generation and tablet fencing, and bounded idempotent retry.
        </p>
        <div className="reference-grid">
          <a className="reference-card" href="#/docs/regional-stream">
            <span>SDK</span>
            <strong>Regional Stream</strong>
            <p>Keyed routing across replicated shards, atomic batches, and coordinated consumers.</p>
            <em aria-hidden="true">Read →</em>
          </a>
          <a className="reference-card" href="#/docs/regional-queue">
            <span>SDK</span>
            <strong>Regional Queue</strong>
            <p>The complete lease, retry, dead-letter, and redrive lifecycle through one fenced API.</p>
            <em aria-hidden="true">Read →</em>
          </a>
          <a className="reference-card" href="#/docs/regional-cache">
            <span>SDK</span>
            <strong>Regional Cache</strong>
            <p>Strict typed values, compare-and-set, transactions, fenced locks, and explicit expiry.</p>
            <em aria-hidden="true">Read →</em>
          </a>
          <a className="reference-card" href="#/docs/regional-bus">
            <span>SDK</span>
            <strong>Regional Event Bus</strong>
            <p>Long poll, redrive, schemas, connectors, and authenticated managed target delivery.</p>
            <em aria-hidden="true">Read →</em>
          </a>
        </div>
      </Topic>
    </>
  );
}

/* --------------------------------------------------------------------------
   Quickstart
   -------------------------------------------------------------------------- */

export function QuickstartBody() {
  return (
    <>
      <Step index={1} id="start-node" title="Start a node">
        <p>
          Keep this terminal running. Every SDK below talks to the native HTTP endpoint at{" "}
          <code>127.0.0.1:7601</code>. Set <code>EPOCH_URL</code> to use another node address.
        </p>
        <CodeBlock label="Terminal A · repository root" value={nodeStart} />
      </Step>

      <Step index={2} id="install-sdk" title="Install the SDK">
        <p>
          The SDKs are beta candidates and repository-local. These setup commands use the checked-in package
          rather than implying a public registry release.
        </p>
        <CodeTabs
          label="SDK setup"
          samples={samplesFrom(
            (guide) => guide.setup,
            () => "Terminal · setup",
          )}
          collapsible={false}
        />
      </Step>

      <Step index={3} id="write-example" title="Create, publish, consume, and acknowledge">
        <p>
          Seed mode creates both resources with explicit local durability, appends a Stream event, enqueues
          two jobs, acquires one lease, and acknowledges it.
        </p>
        <CodeTabs
          label="Walkthrough source"
          samples={samplesFrom(
            (guide) => guide.source,
            (guide) => guide.filename,
          )}
        />
      </Step>

      <Step index={4} id="run-seed" title="Run the first half">
        <p>When seed mode asks for a restart, leave this terminal open.</p>
        <CodeTabs
          label="Run"
          samples={samplesFrom(
            (guide) => guide.run,
            () => "Terminal · run",
          )}
          collapsible={false}
        />
      </Step>

      <p className="docs-nextstep">
        Next: <a href="#/docs/restart">restart the node and verify what survived →</a>
      </p>
    </>
  );
}

/* --------------------------------------------------------------------------
   Restart verification
   -------------------------------------------------------------------------- */

export function RestartBody() {
  return (
    <>
      <Step index={1} id="restart-node" title="Restart the same data directory">
        <p>
          Stop only the process. Keep <code>.epoch</code>, restart the node, then run the selected SDK in{" "}
          <code>verify</code> mode.
        </p>
        <CodeBlock label="Terminal A · restart" value={nodeRestart} />
      </Step>

      <Topic id="what-survives" title="What the verify run proves">
        <div className="verification-grid">
          <EvidenceCard label="Stream" claim="One record returns at offset 0.">
            The append was fsynced and replayed from the standalone journal.
          </EvidenceCard>
          <EvidenceCard label="Queue" claim="Only the unacknowledged job returns.">
            The message and the earlier lease settlement both survived restart.
          </EvidenceCard>
          <EvidenceCard label="Disk" claim="Segmented WAL remains local.">
            Evidence lives under <code>.epoch/engine-wal/</code>; it is not a replica or backup.
          </EvidenceCard>
        </div>
      </Topic>

      <p className="docs-nextstep">
        Next: <a href="#/docs/guarantees">read exactly what local durable does and does not claim →</a>
      </p>
    </>
  );
}

/* --------------------------------------------------------------------------
   Guarantees & errors
   -------------------------------------------------------------------------- */

export function GuaranteesBody() {
  return (
    <>
      <Topic id="scope" title="What local durable covers">
        <div className="guarantee-grid">
          <div className="guarantee-grid__yes">
            <p className="eyebrow">What it does</p>
            <ul>
              <li>Fsyncs accepted Stream and Queue mutations before applying them.</li>
              <li>Replays checksum-valid records after a process restart.</li>
              <li>Persists queue leases, settlements, retries, and redrives.</li>
            </ul>
          </div>
          <div className="guarantee-grid__no">
            <p className="eyebrow">What it does not do</p>
            <ul>
              <li>Replicate to another process, host, zone, or region.</li>
              <li>Survive loss of the machine and its storage.</li>
              <li>Provide snapshots, compaction, PITR, or quorum acknowledgement.</li>
            </ul>
          </div>
        </div>
      </Topic>

      <Topic id="errors" title="Error contract">
        <div className="error-contract">
          <div>
            <h3>Transport-retryable does not mean mutation-safe.</h3>
            <p>
              The SDKs perform no hidden retries. A timeout can leave a write outcome unknown, so inspect the
              typed error and the operation’s idempotency contract before trying again.
            </p>
          </div>
          <dl>
            {languageGuides.map((candidate) => (
              <div key={candidate.id}>
                <dt>{candidate.label}</dt>
                <dd>
                  <code>{candidate.errorType}</code>
                  <span>{candidate.errorDetail}</span>
                </dd>
              </div>
            ))}
          </dl>
        </div>
      </Topic>
    </>
  );
}

/* --------------------------------------------------------------------------
   Regional runtime milestone
   -------------------------------------------------------------------------- */

export function ClusterMilestoneBody() {
  return (
    <>
      <Topic id="scope" title="What the regional runtime does today">
        <p>
          A regional deployment accepts 3–1,024 physical Rust nodes. One dedicated Catalog and independent
          three- or five-voter Cache, Stream, Queue, and Event Bus tablets run behind resource/shard routing;
          each node materializes only the groups assigned to it. Managed metadata commits through Rust Catalog
          consensus; three replaceable Go replicas reconcile through one fenced owner and expose placement to
          the browser; the console never contacts a storage node. The public SDK quickstart remains standalone
          and
          <code> local_durable</code>.
        </p>
        <p>
          Nodes report configured region, zone, rack, class, and live group capacity; Go validates requested
          regions, minimum zones/racks, exclusions, class, distinct three/five-voter placement, and
          incremental capacity before touching the Catalog. From fresh topology it serializes one automatic
          policy repair, failure-domain repair, or load-improving move per resource. Rust adds the learner,
          waits for catch-up, enters joint consensus, finalizes the target, and reopens durably. Fleet-wide
          topology-plan reservation and extended clock-fault testing remain open; these regional routes remain
          experimental.
        </p>
        <p>
          Regional reads default to a safe leader <code>ReadIndex</code>, wait for majority confirmation and
          local profile apply, and expose exact barrier evidence; callers must explicitly request{" "}
          <code>local_stale</code> to bypass that barrier. Queue acquire can now declare request credit and a
          per-consumer <code>max_in_flight</code> window; the replicated transition returns exact saturation
          and remaining-capacity evidence, and settlement replenishes the window.
        </p>
        <p>
          Stream append can now carry 1–1,000 correlated records through none, gzip, LZ4, Snappy, or Zstd
          frames with hard compressed and expanded limits; the complete batch becomes visible atomically and
          exact retries retain every sequence-to-offset result. A Stream consumer group can now replicate its
          next offset, commit forward, reset explicitly, observe lag, and replay from that checkpoint;
          caller-supplied generations fence an old or conflicting member across failover and EPRS rebuild.
        </p>
        <p>
          Canonical command v4 now commits per-partition time, persisted-byte, and record bounds; the regional
          leader proposes idle-stream maintenance at the first replicated deadline, and every voter preserves
          the same base offset, retention watermark, and stale-checkpoint signal through checkpoint restore.
          Logical shard 0 now also replicates bounded join, heartbeat, leave, leader-owned dead-member expiry,
          one membership generation, and deterministic assignment of every Stream shard.
        </p>
        <p>
          These are experimental HTTP/tablet slices, not yet cooperative revoke, atomic checkpoint handoff,
          native bidirectional streaming, automatic client batching, or compression negotiation. The separate
          regional Stream, Queue, Cache, and Event Bus v1 clients expose the implemented operations with
          leader/fence-aware Go, Java, and Python routing. Stream resources can now route one versioned UTF-8
          key across several independently replicated shards while failing closed on a concurrent generation
          change.
        </p>
        <p>
          Stream session assignment is coordinated but remains separate from each shard&apos;s
          checkpoint-owner fence; Queue delivery and Event Bus pull/long poll remain request/response rather
          than managed streaming sessions. Event Bus source leaders now execute signed HTTP/webhook,
          Queue/Stream, API destination, endpoint-pool, function, and connector targets after a replicated
          lease. The current regional leaders also propose Stream retention/session, Queue timer, Cache
          value/lock, and Event Bus lease/archive-retention commands at exact replicated deadlines; topology
          reports node-local scheduler and target-worker counters. Managed HTTP/gRPC and regional HTTP require
          a shared deny-by-default bearer policy; the operator deployment also requires public TLS and
          peer/control mTLS. The v2 policy additionally accepts short-lived EdDSA OIDC tokens and writes
          fail-closed, tamper-evident authorization journals. Remote JWKS discovery, certificate issuance, and
          externally immutable audit retention remain open.
        </p>
      </Topic>

      <Topic id="evidence" title="Observed evidence">
        <div className="verification-grid">
          <EvidenceCard
            label="Majority"
            claim="Catalog and data groups commit through durable voter majorities."
          >
            Generation/tablet fences reject stale routes; default reads require quorum-confirmed ReadIndex
            evidence with no silent downgrade.
          </EvidenceCard>
          <EvidenceCard
            label="Queue flow"
            claim="Consumer credit cannot exceed its declared live-lease window."
          >
            Repeated receive saturates at zero; Ack, Nack, Release, Reject, or expiry processing replenishes
            capacity from replicated state.
          </EvidenceCard>
          <EvidenceCard
            label="Queue SDK recovery"
            claim="Lease, retry, dead-letter, redrive, and settle survive leader loss."
          >
            The real Python client preserves <code>docs-python-redrive-v1</code>, route fences, and opaque
            lease tokens while the Docker campaign kills the Queue leader and later reopens every voter from
            the same volumes.
          </EvidenceCard>
          <EvidenceCard
            label="Cache SDK recovery"
            claim="Typed values, CAS, transaction, fencing, and expiry survive leader loss."
          >
            The Python client executes the complete shard-0 lifecycle after Cache leadership changes, then the
            old voter catches up and all three reopen the same committed state.
          </EvidenceCard>
          <EvidenceCard
            label="Event Bus SDK recovery"
            claim="Ingress, integration state, managed delivery, and settlement survive leader loss."
          >
            The real process campaign emits one structured managed CloudEvent, converges the acknowledgement,
            reopens every voter, and recovers the full replicated integration state.
          </EvidenceCard>
          <EvidenceCard
            label="Signed webhook recovery"
            claim="A 503 retry becomes one durable two-attempt acknowledgement."
          >
            A real receiver observes attempts 1 and 2 with one delivery ID and distinct signatures. All three
            voters converge the failed/Ack history and return it after every process reopens existing storage.
          </EvidenceCard>
          <EvidenceCard
            label="Stream batch"
            claim="Every compressed frame is bounded before one atomic replicated apply."
          >
            Five codec modes return exact per-sequence offsets; real-runtime and Python-gzip container tests
            prove retry, failover, and EPRS recovery without changing v1 append bytes.
          </EvidenceCard>
          <EvidenceCard
            label="Stream group"
            claim="Checkpoint progress and ownership fences survive leader and process loss."
          >
            Commit, reset, lag, and replay converge on every voter; stale or wrong generations are durable
            rejected outcomes without moving the next offset.
          </EvidenceCard>
          <EvidenceCard
            label="Stream retention"
            claim="Time, byte, and combined deletion advances through one committed boundary."
          >
            Configure, leader-owned idle maintenance, append-triggered expiry, out-of-range checkpoint
            signaling, exact retry, three-voter convergence, and native snapshot restore are covered without
            renumbering offsets.
          </EvidenceCard>
          <EvidenceCard
            label="Admission + observation"
            claim="Go checks zone/rack policy and capacity, then reports actual serving routes."
          >
            A limiting node rejects before catalog apply; leader loss becomes degraded two-voter placement.
          </EvidenceCard>
          <EvidenceCard
            label="Recovery"
            claim="Go intent and Rust groups recover from their owned durable state."
          >
            Control restart preserves exact retries; a full data-plane <code>SIGKILL</code> cycle reopens the
            same EPRS volumes and profile digests.
          </EvidenceCard>
          <EvidenceCard
            label="Trust baseline"
            claim="Go and Rust authorize the action at the parsed tenant scope."
          >
            Cross-tenant lists are filtered, Go uses a distinct Rust workload credential, and bounded decision
            logs contain no bearer value or payload.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="proofs" title="Run the proofs">
        <CodeBlock
          label="Disposable fixed-group and regional proofs"
          value={
            "make test-stream-tablet\nmake test-queue-tablet\nmake test-cache-tablet\nmake test-bus-tablet\nmake test-regional-runtime"
          }
        />
      </Topic>
    </>
  );
}

/* --------------------------------------------------------------------------
   Replicated control metadata
   -------------------------------------------------------------------------- */

export function ControlPlaneHABody() {
  return (
    <>
      <Topic id="ownership" title="One authority, three replaceable controllers">
        <p>
          Managed desired documents, status, generation high-water marks, tombstones, request outcomes, and
          change cursors commit in the three- or five-voter Rust Catalog. Every read crosses a
          quorum-confirmed
          <code> ReadIndex</code> barrier. Go keeps only a replaceable lease cache and advisory count.
        </p>
        <p>
          The operator runs three stable, host-anti-affined control pods with a two-pod disruption budget. A
          replicated lease names the current owner, fence, and expiry. Status, materialization, membership
          planning, and delete carry that guard, so a stale pod cannot mutate after failover.
        </p>
      </Topic>

      <Topic id="atomicity" title="Keep related state changes atomic">
        <div className="verification-grid">
          <EvidenceCard label="Desired batch" claim="Commit 1–128 resource specs all or nothing.">
            Names are normalized, distinct, and canonically sorted before one Catalog proposal. A generation
            conflict leaves every member unchanged.
          </EvidenceCard>
          <EvidenceCard label="Admission" claim="Reserve capacity with native materialization.">
            The command carries every placement plus a complete current node-capacity observation. Stale,
            partial, or overcommitted input fails before allocating any tablet.
          </EvidenceCard>
          <EvidenceCard label="Delete" claim="Remove desired and native state under one fence.">
            HTTP and gRPC both delegate through the reconciler; a crash cannot acknowledge only half of the
            managed deletion.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="operations" title="Resolve outcomes and resume change streams">
        <p>
          <code>BatchApplyResources</code> returns replicated desired results in canonical name order.
          <code> GetOperation</code> requires the exact affected resource-name set and read authorization for
          every scope; the request token by itself is not a credential. Rejected commands retain those names
          so their definite failure is still safe to inspect. An uncommitted proposal has no durable identity
          set and remains undisclosed until its outcome can be authorized exactly.
        </p>
        <CodeBlock
          label="resume contract"
          value={`WatchResourceChangesRequest { after_cursor: previous.next_cursor, batch_size: 100 }

WatchResourceChangesResponse {
  earliest_cursor: 37   // oldest retained cursor
  latest_cursor: 812    // current Catalog high-water mark
  next_cursor: 136      // last cursor scanned in this bounded page
  changes: [...]        // only caller-authorized changes
}`}
          collapsible={false}
        />
        <p>
          Resume with <code>next_cursor</code>, not <code>latest_cursor</code>. Tenant filtering can produce
          an empty visible batch while the scanned checkpoint advances. Compacted and future cursors fail
          explicitly rather than skipping state.
        </p>
      </Topic>

      <Topic id="migration" title="Import the previous single-owner database once">
        <p>
          Ordered startup lets pod zero read one consistent bbolt image and atomically import live desired and
          status records plus every live or tombstoned generation. The old file remains mounted as rollback
          evidence before pods one and two start. Historical request tokens are not reconstructed because the
          old record does not contain the new canonical Catalog command. The atomic import currently accepts
          at most 4,096 live-or-tombstoned generation records within the 512 KiB command and 4 MiB native
          checkpoint bounds; larger legacy registries fail startup and require an explicit migration tool
          before upgrade.
        </p>
      </Topic>

      <Topic id="limits" title="Current evidence boundary">
        <p>
          Local unit suites and real three-node tests cover ownership fencing, exact replay, batch conflicts,
          capacity refusal, operation lookup, change resume, managed delete, snapshot recovery, and legacy
          import. A clean three/five-controller capture additionally completed owner kill/pause/takeover,
          maximum gRPC batches, conflicting OCC, scoped operation lookup, delete/recreate, Catalog-leader lost
          acknowledgements, majority loss, all-voter reopen, and actual stale-watch rejection. It retained
          20/24 exact operations, 135 desired resources per fleet, and matching digests for all four profiles.
        </p>
        <p>
          The beta.12 release commit passed the three- and five-controller campaigns with the public Go, Java,
          and Python SDKs. Independent verification covered all 516 receipts, including lost replies, owner
          changes, and stale watch checkpoints. A public request-token retention window, horizontal metadata
          sharding, and long-duration clock-fault evidence remain open.
        </p>
        <p>
          Read the full decision in{" "}
          <a href={`${repositoryDocsUrl}/adr/0050-replicated-control-metadata-and-ha.md`}>ADR-0050</a> and the{" "}
          <a href={`${repositoryDocsUrl}/CONTROL_HA_CERTIFICATION.md`}>HA evidence and promotion boundary</a>.
        </p>
      </Topic>
    </>
  );
}

export function DeploymentBody() {
  return (
    <>
      <Note title="Private-beta installation boundary">
        The operator installs N physical nodes with three- or five-voter groups, mandatory TLS/mTLS, three
        lease-fenced control replicas, scheduled encrypted semantic backups, guarded data-node upgrades, and
        explicit learner-first voter replacement. Go can automatically repair an excluded voter; Kubernetes
        rack attestation remains open. The beta.12 Kubernetes lifecycle passed with the same binary under two
        tags. Mixed-version compatibility and cloud-object destinations remain open.
      </Note>

      <Topic id="kubernetes" title="Install on Kubernetes">
        <p>
          The <code>EpochCluster</code> controller accepts 3–1,024 physical nodes. It renders stable peer
          identities, provisions one PVC per data node and control replica, validates policy, credential, TLS,
          backup key, and RWX destination references before creating workloads, and reports observed readiness
          through status conditions.
        </p>
        <CodeBlock label="shell" value={kubernetesInstall} />
      </Topic>

      <Topic id="live-campaign" title="Prove the live managed lifecycle">
        <p>
          The release campaign creates a pinned one-control/four-worker Kind cluster and proves mTLS install,
          all-profile traffic, encrypted backup, one automatic compacted-log voter repair, backup-gated
          rollout, fresh-cluster restore, exact state digests, and post-restore writes. It deletes the cluster
          on every exit path and writes a SHA-256-bound evidence bundle.
        </p>
        <CodeBlock label="shell" value={kubernetesAlphaExitCampaign} />
        <div className="evidence-grid">
          <EvidenceCard label="Topology" claim="Placement is derived from observed three-of-four voters.">
            The campaign does not assume that physical nodes 1/2/3 host every tablet; the same planner covers
            N physical nodes and bounded three- or five-voter groups.
          </EvidenceCard>
          <EvidenceCard
            label="Recovery"
            claim="Backup, automatic repair, rollout, and restore pass in one run."
          >
            An automatically selected learner catches up from a refreshed native snapshot after compaction,
            Catalog finalizes the target, and a separate restored cluster matches every source digest.
          </EvidenceCard>
          <EvidenceCard label="Claim ceiling" claim="The rollout is not mixed-version certification.">
            Both rollout tags resolve to one immutable node image ID. No production SLO, RPO, RTO, throughput,
            latency, or multi-region claim is inferred.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="release-artifacts" title="Verify release artifacts">
        <p>
          A release publishes separate node, control, operator, CLI, and compatibility manifests for Linux
          amd64 and arm64. Epoch never publishes <code>latest</code>. Resolve an exact tag, verify its
          immutable manifest digest against the tag-only workflow identity and GitHub attestations, review the
          platform-specific SPDX SBOM, and deploy by digest. See the{" "}
          <a href={`${repositoryDocsUrl}/RELEASE_ARTIFACTS.md#verified-beta12-images`}>
            verified beta.12 image digests
          </a>{" "}
          and{" "}
          <a href="https://github.com/Ripan-Roy/epoch/releases/tag/v0.2.0-beta.12">
            downloadable inventories
          </a>
          .
        </p>
        <CodeBlock label="shell" value={releaseArtifactVerification} />
        <div className="evidence-grid">
          <EvidenceCard label="Pull request" claim="Candidate artifacts cannot be published.">
            CI builds and inspects all five non-root images and retains structurally validated SPDX evidence
            without logging in to a registry.
          </EvidenceCard>
          <EvidenceCard label="Release tag" claim="The immutable manifest is bound to exact main source.">
            Only a synchronized version tag at the current <code>main</code> can publish, attest, keylessly
            sign, verify, and create the curated prerelease.
          </EvidenceCard>
          <EvidenceCard label="Platform evidence" claim="Every architecture has its own package inventory.">
            Separate amd64 and arm64 SBOM attestations prevent one generic document from standing in for the
            actual platform selected by the runtime.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="cli" title="Use the management CLI">
        <p>
          The CLI uses the generated RegionalAdmin gRPC contract for fully qualified resource operations and
          the HTTP health boundary for diagnostics. Apply and delete receive fresh idempotency tokens; delete
          may also fence an expected generation.
        </p>
        <CodeBlock label="shell" value={managementCli} />
      </Topic>

      <Topic id="source-connectors" title="Ingest from source connectors">
        <p>
          The active Event Bus tablet leader can ingest bounded HTTP/CloudEvents batches, immutable
          S3-compatible/Azure/GCS objects, PostgreSQL logical replication, MySQL row binlogs, and Kafka
          records. Every record receives a deterministic proposal identity; the replicated checkpoint advances
          before PostgreSQL LSN feedback or Kafka group-offset commit.
        </p>
        <CodeBlock label="http" value={sourceConnectorContract} />
        <div className="evidence-grid">
          <EvidenceCard label="Storage" claim="Immutable identity fences every object cursor.">
            Lexically ordered, bounded objects resume from a version/ETag-fenced key. Malformed objects route
            to durable connector errors.
          </EvidenceCard>
          <EvidenceCard label="Relational CDC" claim="Only complete transactions advance.">
            PostgreSQL waits for Commit LSN and MySQL waits for XID/COMMIT before advancing a bounded
            transaction checkpoint.
          </EvidenceCard>
          <EvidenceCard label="Kafka" claim="The replicated Epoch cursor is authoritative.">
            Epoch seeks every assignment generation to its replicated per-partition cursor and commits the
            external consumer-group offsets only after its own checkpoint.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="soak" title="Run resumable fault evidence">
        <p>
          Each round drives all four profiles through control loss, profile-leader loss, catch-up, and an
          all-voter reopen. Attempt state is atomic, every retained artifact is SHA-256 bound, and completion
          is an Ed25519-signed canonical manifest. The accelerated profile validates this machinery; only the
          long profile counts successful active runtime toward the separate 30-day gate.
        </p>
        <CodeBlock label="shell" value={soakCampaign} />
        <div className="evidence-grid">
          <EvidenceCard
            label="Resume"
            claim="Completed rounds are never silently rerun or combined across builds."
          >
            Plan, complete source-tree, image, platform, and runtime identity must match; an unfinished
            attempt becomes explicit interrupted evidence before the same round retries.
          </EvidenceCard>
          <EvidenceCard
            label="Integrity"
            claim="Manifest, event log, results, and logs are independently verifiable."
          >
            Canonical JSON, safe relative paths, byte counts, SHA-256 receipts, public-key fingerprint, and
            the Ed25519 signature all fail closed on tampering.
          </EvidenceCard>
          <EvidenceCard
            label="Claim ceiling"
            claim="Accelerated success is not a latency or availability SLO."
          >
            Offline and failed time do not count toward 30 days, and Docker host faults do not stand in for
            multi-zone, disk, network, or cloud outage certification.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="operations" title="Operational evidence and limits">
        <p>
          Regional topology exposes source poll passes, batches, applied/error-routed records, checkpoints,
          errors, backup/checkpoint state, and the last bounded error. Real-process tests prove cursor
          propagation, distributed backup capture, all-profile restore, all-voter restart, and exact state
          reopen. A pinned live service matrix covers SeaweedFS/S3, PostgreSQL, MySQL, and Kafka. Azure/GCS
          live emulators, cloud workload identity, load/soak, and crash-at-every-network-boundary
          certification remain production gates.
        </p>
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Operator guide"
            title="Kubernetes installation and lifecycle"
            description="Images, CRD, RBAC, secret delivery, status, storage, upgrade boundaries, and uninstall behavior."
            href={`${repositoryDocsUrl}/KUBERNETES_OPERATOR.md`}
          />
          <ReferenceCard
            eyebrow="Release evidence"
            title="Live Kubernetes alpha-exit campaign"
            description="Pinned topology, exact lifecycle stages, local command, evidence schema, CI artifact, cleanup behavior, and claim boundary."
            href={`${repositoryDocsUrl}/KUBERNETES_ALPHA_EXIT.md`}
          />
          <ReferenceCard
            eyebrow="Architecture decision"
            title="Product runtime closure"
            description="The operator, replicated control set, CLI, source ingestion, deployment, and release-evidence boundaries delivered by the managed runtime."
            href={`${repositoryDocsUrl}/adr/0038-product-runtime-closure.md`}
          />
          <ReferenceCard
            eyebrow="Supply chain"
            title="Release artifacts and verification"
            description="Exact image names, no-latest policy, immutable digest verification, signatures, provenance, SBOMs, and non-claims."
            href={`${repositoryDocsUrl}/RELEASE_ARTIFACTS.md`}
          />
          <ReferenceCard
            eyebrow="CLI guide"
            title="Management CLI"
            description="Strict manifests, fully qualified names, idempotency, OCC, diagnostics, and transport limits."
            href={`${repositoryDocsUrl}/CLI.md`}
          />
          <ReferenceCard
            eyebrow="Source contract"
            title="Source connectors"
            description="HTTP, immutable object, PostgreSQL, MySQL, and Kafka configuration, cursor invariants, failure ordering, and conformance."
            href={`${repositoryDocsUrl}/SOURCE_CONNECTORS.md`}
          />
          <ReferenceCard
            eyebrow="Recovery guide"
            title="Regional backup and restore"
            description="Distributed quorum barriers, canonical manifests, encryption, retention, status, and fresh-cluster restore."
            href={`${repositoryDocsUrl}/REGIONAL_BACKUP_RESTORE.md`}
          />
          <ReferenceCard
            eyebrow="Reliability evidence"
            title="Resumable load, fault, and soak campaigns"
            description="Exact identity, atomic resumption, typed invariants, artifact receipts, Ed25519 signatures, duration gates, and non-claims."
            href={`${repositoryDocsUrl}/SOAK_TESTING.md`}
          />
          <ReferenceCard
            eyebrow="Architecture decision"
            title="Source checkpoint coupling"
            description="Reader isolation, authoritative cursors, post-checkpoint acknowledgements, session fencing, and remaining beta gates."
            href={`${repositoryDocsUrl}/adr/0040-initial-source-adapter-checkpoint-coupling.md`}
          />
          <ReferenceCard
            eyebrow="Architecture decision"
            title="Tag-only OCI supply chain"
            description="Exact-main publication, component boundaries, platform evidence, keyless identity, and deferred package artifacts."
            href={`${repositoryDocsUrl}/adr/0041-tag-only-oci-supply-chain.md`}
          />
        </div>
      </Topic>
    </>
  );
}

/* --------------------------------------------------------------------------
   Identity and audit
   -------------------------------------------------------------------------- */

export function IdentityAuditBody() {
  return (
    <>
      <Note title="Production boundary">
        Epoch verifies pinned Ed25519 OIDC access tokens without a network call and durably records every
        authentication failure and authorization decision before an allowed operation continues. The current
        journal is tamper-evident local storage, not a centralized or externally immutable archive.
      </Note>

      <Topic id="contract" title="One identity contract in Go and Rust">
        <p>
          Policy v2 keeps optional fingerprinted break-glass principals and adds exact issuer, audience, key,
          lifetime, role, and four-part tenant-scope checks. Unknown algorithms, keys, roles, duplicate JSON
          names, ambiguous timestamps, and revoked token IDs fail closed. Actions are derived only from the
          policy role map; access tokens cannot introduce their own permissions.
        </p>
        <div className="evidence-grid">
          <EvidenceCard label="Algorithm" claim="Only pinned EdDSA keys are accepted.">
            Each compact JWT must select a configured OKP/Ed25519 key by an exact <code>kid</code>. Canonical
            base64url and an exact signature are mandatory.
          </EvidenceCard>
          <EvidenceCard label="Lifetime" claim="Long-lived and replay-revoked tokens are rejected.">
            The issuer policy bounds clock skew and maximum lifetime. A SHA-256 fingerprint of a token's
            <code>jti</code> can be placed in the bounded emergency revocation list.
          </EvidenceCard>
          <EvidenceCard label="Scope" claim="Every request is authorized at all four tenant levels.">
            Organization, project, environment, and namespace claims are exact identifiers. Collection reads
            remove records outside the caller's allowed scope.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="configure" title="Configure policy and durable paths">
        <p>
          Copy trusted public keys from the issuer into a private policy file and mount the same policy into
          the control and data planes. Overlap old and new keys during rotation. Persist the two journal paths
          on their respective PVCs; the operator and regional Compose deployment already render these paths.
        </p>
        <CodeBlock label="identity-policy-v2.json" value={identityPolicy} />
        <CodeBlock label="shell" value={identityRuntime} />
      </Topic>

      <Topic id="call" title="Call an authenticated boundary">
        <p>
          HTTP uses one <code>Authorization: Bearer</code> value. RegionalAdmin gRPC uses the same value in
          lowercase <code>authorization</code> metadata. A printable request ID of at most 128 bytes joins the
          response, structured diagnostics, and durable authorization record without storing the credential.
        </p>
        <CodeBlock label="shell" value={identityRequest} />
      </Topic>

      <Topic id="audit" title="Export tenant-filtered authorization history">
        <p>
          Callers need the distinct <code>audit.read</code> action. Export access is audited before the chain
          is read, every record is integrity-checked, and the result is filtered to the caller's tenant scope.
          Pages contain 1–1,000 records; use the returned decimal-string <code>next_sequence</code> as the
          next cursor. Go and each Rust node own separate ordered histories—there is no implied global order.
        </p>
        <CodeBlock label="shell" value={auditExport} />
      </Topic>

      <Topic id="failure" title="Failure and recovery semantics">
        <div className="evidence-grid">
          <EvidenceCard label="Durability" claim="Allowed work waits for the audit fsync.">
            Each canonical NDJSON record links the previous SHA-256 digest. The next protected allow path
            returns unavailable if a required append cannot be persisted.
          </EvidenceCard>
          <EvidenceCard label="Integrity" claim="Detected corruption makes the journal sticky-failed.">
            Startup and every export verify the complete chain. Preserve the damaged owner-only file for
            investigation; restore service with an independently retained valid journal or a new reviewed
            deployment according to incident policy.
          </EvidenceCard>
          <EvidenceCard label="Current limit" claim="Local evidence is not WORM compliance.">
            Remote acknowledged delivery, retention enforcement, signed merged exports, policy-change history,
            hot policy reload, RS256/ES256, and discovery/JWKS refresh remain production work.
          </EvidenceCard>
        </div>
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Contract"
            title="Identity and audit specification"
            description="Policy formats, OIDC validation, rotation, durable record hashing, export behavior, and exact beta non-claims."
            href="https://github.com/Ripan-Roy/epoch/blob/main/spec/auth/README.md"
          />
          <ReferenceCard
            eyebrow="Architecture decision"
            title="OIDC and durable authorization audit"
            description="Threat boundary, fail-closed ordering, storage ownership, consequences, and rejected alternatives."
            href={`${repositoryDocsUrl}/adr/0048-oidc-and-durable-authorization-audit.md`}
          />
          <ReferenceCard
            eyebrow="API"
            title="Identity route and error contracts"
            description="Action mapping, HTTP and gRPC outcomes, audit paths, strict cursors, and per-process ordering."
            href={`${repositoryDocsUrl}/API_CONTRACTS.md#68-identity-authentication-and-authorization`}
          />
          <ReferenceCard
            eyebrow="Security"
            title="Security model"
            description="Implemented controls, target production matrix, evidence, residual risk, and disclosure process."
            href={`${repositoryDocsUrl}/SECURITY.md`}
          />
        </div>
      </Topic>
    </>
  );
}

export function ObservabilityBody() {
  return (
    <>
      <Note title="Measured, bounded, and vendor-neutral">
        Epoch separates internal metrics from public traffic, fingerprints tenant scope, caps admitted tenant
        series, and never uses resource names, keys, consumer IDs, or payload fields as metric labels. Missing
        latency evidence stays unknown; the console does not invent a cause.
      </Note>

      <Topic id="signals" title="Collect metrics, logs, and traces">
        <p>
          The Rust node, Go control plane, and Redis/Kafka/AMQP gateway expose Prometheus metrics, stable
          request correlation, structured logs, and optional OTLP/HTTP traces. W3C context crosses HTTP, gRPC,
          regional calls, and translated compatibility operations.
        </p>
        <CodeBlock label="shell" value={observabilityRuntime} />
        <div className="evidence-grid">
          <EvidenceCard label="Metrics" claim="Customer traffic cannot create unbounded labels.">
            Closed profile, operation, outcome, stage, and protocol vocabularies sit behind a fixed tenant
            budget with an explicit overflow counter.
          </EvidenceCard>
          <EvidenceCard label="Logs" claim="One request ID joins safe structured events.">
            Completion logs carry request, event, trace, operation, status, and duration fields without bearer
            credentials or payloads.
          </EvidenceCard>
          <EvidenceCard label="Traces" claim="One canonical W3C context crosses process boundaries.">
            Invalid parents fail closed. Each service batches OTLP spans and performs a bounded shutdown
            flush. Legacy opaque values remain recoverable but are never forwarded or accepted on new writes.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="queries" title="Query the golden request signals">
        <p>
          Start with rate, errors, duration, and saturation/cardinality. This increment measures regional
          routing, replication, and storage; the closed schema reserves quota, hot-partition, target, and
          client stages until those measurements exist.
        </p>
        <CodeBlock label="PromQL" value={observabilityPromql} />
      </Topic>

      <Topic id="why-slow" title="Explain why a resource is slow">
        <p>
          Choose <strong>Why slow?</strong> beside a regional resource, or call the same authenticated control
          endpoint. Authorization uses the exact organization, project, environment, and namespace. Results
          include measured p99, sample count, source node, dominant stage, and a bounded recommendation.
        </p>
        <CodeBlock label="shell" value={observabilityDiagnostic} />
      </Topic>

      <Topic id="deploy" title="Deploy the collector, dashboard, and alerts">
        <p>
          The Kubernetes operator exposes only internal node and control metrics Services and accepts a
          validated OTLP endpoint. Import the checked-in Grafana dashboard, load the Prometheus rules, and use
          the memory-limited collector template with your backend credentials supplied by its secret manager.
        </p>
        <CodeBlock label="yaml + shell" value={observabilityKubernetes} />
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Operations guide"
            title="Observability and diagnostics"
            description="Ports, metric contract, PromQL, W3C propagation, Kubernetes setup, runbooks, and claim boundary."
            href={`${repositoryDocsUrl}/OBSERVABILITY.md`}
          />
          <ReferenceCard
            eyebrow="Architecture decision"
            title="Bounded observability"
            description="Why tenant labels are fingerprinted and capped, and how trace context crosses every implemented boundary."
            href={`${repositoryDocsUrl}/adr/0045-bounded-observability-and-trace-propagation.md`}
          />
        </div>
      </Topic>

      <Topic id="sdk" title="Propagate context from SDK applications">
        <p>
          Go, Java, and Python event envelopes accept an optional canonical <code>traceparent</code>,
          preserving correlation with durable data. Configure the ecosystem OpenTelemetry HTTP instrumentation
          to inject the current header for client spans. Do not synthesize trace IDs or reuse a parent for
          unrelated work.
        </p>
      </Topic>

      <Topic id="limits" title="Read the current evidence boundary">
        <p>
          This release measures process, request, protocol, reconciliation, and latency-stage signals.
          Detailed gauges for every PRD profile item—such as fragmentation, every queue age, and connector
          batch-size distributions—remain profile-instrumentation work. The dashboard is operational evidence,
          not a production availability or latency SLO claim.
        </p>
      </Topic>
    </>
  );
}

export function GuardedUpgradeBody() {
  return (
    <>
      <Note title="An image change is a plan, not a rollout">
        The operator holds the StatefulSet partition at the replica count until an encrypted backup completes
        after the request begins. It then releases exactly one ordinal only after Rust preflight and
        term-fenced leadership drain succeed.
      </Note>

      <Topic id="configure" title="Configure the guardrails">
        <p>
          The defaults are a one-hour maximum backup age, a 15-minute deadline per active step, and automatic
          rollback. A retry token explicitly creates a new request identity for the same failed target image.
        </p>
        <CodeBlock label="yaml" value={guardedUpgradeSpec} />
      </Topic>

      <Topic id="forward" title="One-ordinal forward path">
        <p>
          Each target passes <code>WaitingForBackup → Preflight → Draining → Updating → Verifying</code>.
          Preflight validates every group cluster-wide: one leader, one term view, stable three/five-voter
          membership, all-voter apply and replication progress, no pending snapshot, and no fail-stop. Drain
          chooses a caught-up active successor and fences transfer by group epoch and leader term. Exact
          target image plus Ready status and a second invariant receipt are required before the next lower
          ordinal.
        </p>
      </Topic>

      <Topic id="rollback" title="Stop and guarded rollback">
        <p>
          Invalid receipts, failed Jobs, invariant degradation, unexpected images, or deadlines stop forward
          progress. By default, changed ordinals return to the recorded stable image through the same one-node
          partition boundary, with drain before mutation and verification afterward. If rollback cannot prove
          safety, the phase is <code>Failed</code> and the partition remains fenced.
        </p>
      </Topic>

      <Topic id="observe" title="Observe the durable plan">
        <CodeBlock label="shell" value={guardedUpgradeStatus} />
        <p>
          <code>UpgradeReady</code> is true only in <code>Stable</code>. The state machine persists current
          and target images, request ID, phase, target ordinal, timestamps, mutation marker, verified-node
          count, and a bounded failure message, so operator restart resumes the same boundary.
        </p>
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Operations"
            title="Guarded data-plane upgrades"
            description="State transitions, internal mTLS API, receipt validation, rollback behavior, commands, and release limits."
            href={`${repositoryDocsUrl}/GUARDED_UPGRADES.md`}
          />
          <ReferenceCard
            eyebrow="Architecture decision"
            title="Alpha exit and beta readiness"
            description="The complete security, recovery, replacement, connector, artifact, and evidence gate."
            href={`${repositoryDocsUrl}/adr/0039-alpha-exit-beta-readiness.md`}
          />
        </div>
      </Topic>
    </>
  );
}

export function VoterReplacementBody() {
  return (
    <>
      <Note title="One voter, one committed plan">
        Epoch never swaps a voter by editing a StatefulSet or rewriting a journal. Catalog first commits one
        exact target, then the data-group leader adds only the incoming node as a learner and waits through
        its current commit index before joint consensus.
      </Note>

      <Topic id="contract" title="Learner-first safety contract">
        <p>
          Three- and five-voter groups are supported inside a 3–1,024-node physical region. A target must be
          sorted, remain in the immutable member directory, and differ by one removal plus one addition. Stale
          epochs/generations, conflicting plans, direct placement edits, and multi-voter changes fail before
          Catalog mutation.
        </p>
      </Topic>

      <Topic id="automatic" title="Request automatic placement repair">
        <p>
          Add an assigned node to <code>excluded_node_ids</code>, or tighten a zone/rack/class policy. Go
          applies that desired generation first, then on a later pass selects one deterministic target from a
          fresh complete inventory. Policy repair precedes failure-domain repair, which precedes optional load
          rebalance. Repair requires a reachable quorum; pure rebalance requires every current voter. A
          policy-only update advances Go desired/observed generation while preserving the Rust{" "}
          <code>catalog_generation</code> shared by every tablet routing fence.
        </p>
        <CodeBlock label="shell" value={automaticPlacementRepair} />
      </Topic>

      <Topic id="plan" title="Commit the replacement plan">
        <p>
          The provisional route requires supported TLS, bearer authentication, and cluster-scoped
          <code> catalog.apply</code>. Decimal strings preserve every 64-bit identity. Planning and
          finalization consume neither the Go desired generation nor Rust Catalog generation.
        </p>
        <CodeBlock label="shell" value={voterReplacementPlan} />
      </Topic>

      <Topic id="observe" title="Observe current, target, and committed voters">
        <p>
          While catch-up is active, Go reports <code>pending</code> and separates assigned, bootstrap, target,
          committed, and reachable voter sets. After stable Raft membership equals the target, Catalog
          finalization clears the target, the removed runtime stops, and a fully reachable tablet returns to
          <code> ready</code>. The console displays desired, control-observed, and Catalog generations
          separately so a policy-only change cannot masquerade as a new data-plane routing version.
        </p>
        <CodeBlock label="shell" value={voterReplacementStatus} />
      </Topic>

      <Topic id="recovery" title="Recovery and current limits">
        <p>
          The focused four-node proof commits Stream data on voters 1/2/3, replaces node 3 with node 4,
          verifies the record on node 4, stops node 3, and reopens every journal as voters 1/2/4. The live
          Kubernetes campaign requests this through managed exclusion rather than calling the plan route.
          Transactional multi-resource reservations, split/merge, and Kubernetes rack attestation remain open.
        </p>
        <ReferenceCard
          eyebrow="Operations"
          title="Learner-first voter replacement"
          description="Plan API, catch-up and joint-consensus invariants, status fields, recovery proof, and limits."
          href={`${repositoryDocsUrl}/VOTER_REPLACEMENT.md`}
        />
        <ReferenceCard
          eyebrow="Architecture"
          title="Automatic topology repair and rebalance"
          description="Planner ownership, policy priority, reachability gates, serialization, evidence, and explicit non-claims."
          href={`${repositoryDocsUrl}/adr/0047-automatic-topology-repair-and-rebalance.md`}
        />
      </Topic>
    </>
  );
}

export function BackupRestoreBody() {
  return (
    <>
      <Note title="Semantic, not a directory copy">
        One Catalog leader captures its quorum-confirmed image, derives the exact tablet inventory from that
        checkpoint, and collects every tablet checkpoint from its actual leader. A partial node filesystem is
        never labeled as a regional backup.
      </Note>

      <Topic id="capture" title="Distributed capture contract">
        <p>
          <code>POST /v1/admin/backups</code> requires mTLS, bearer authentication, and the cluster-scoped
          <code> backup.create</code> action. The canonical artifact contains Catalog, Stream, Cache, Queue,
          and Event Bus state; each group carries its membership, epoch, quorum read/applied boundary,
          application digest, and native consensus restore snapshot. Tablet leaders do not need to be
          co-located with the Catalog leader.
        </p>
      </Topic>

      <Topic id="encryption" title="Encryption, publication, and retention">
        <p>
          The managed <code>EPBKAE01</code> envelope uses AES-256-GCM, a fresh nonce, a mounted 32-byte key,
          authenticated metadata, and atomic no-overwrite publication. The operator runs one non-overlapping
          CronJob and records the exact object, manifest digest, key ID, retained count, completion time, and
          latest bounded failure in status.
        </p>
        <CodeBlock label="shell" value={backupStatus} />
      </Topic>

      <Topic id="restore" title="Restore a fresh regional cluster">
        <p>
          Keep the key Secret that protects the selected object, provision fresh data PVCs, and set the
          restore reference before first reconciliation. An init container authenticates and decrypts into
          ephemeral storage; Rust validates the complete Catalog/tablet inventory before creating journals and
          writes a durable completion marker only after startup succeeds. The object and key reference become
          immutable after initialization.
        </p>
        <CodeBlock label="yaml" value={backupRestoreSpec} />
      </Topic>

      <Topic id="limits" title="Current limits">
        <p>
          This is a complete semantic snapshot, not cross-tablet transactional time or log-based PITR. The
          initial managed backend is an encrypted RWX PVC. Cloud-object destinations, external KMS, automated
          scheduled restore drills and measured RPO/RTO remain beta hardening work.
        </p>
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Operations"
            title="Regional backup and restore"
            description="Exact API, encrypted format, Kubernetes prerequisites, restore lifecycle, and non-claims."
            href={`${repositoryDocsUrl}/REGIONAL_BACKUP_RESTORE.md`}
          />
          <ReferenceCard
            eyebrow="Architecture decision"
            title="Alpha exit and beta readiness"
            description="The security, recovery, upgrade, connector, artifact, and evidence gates for beta."
            href={`${repositoryDocsUrl}/adr/0039-alpha-exit-beta-readiness.md`}
          />
        </div>
      </Topic>
    </>
  );
}

/* --------------------------------------------------------------------------
   Consensus recovery
   -------------------------------------------------------------------------- */

export function ConsensusRecoveryBody() {
  return (
    <>
      <Topic id="how-it-works" title="How a checkpoint is taken">
        <p>
          The replicated core can encode a bounded canonical <code>EPSN v2</code> image for Catalog, Stream,
          Queue, Cache, or Event Bus at one voter&apos;s applied Raft index. It fsyncs the checkpoint,
          atomically replaces the EPRS journal with one compacted baseline, then installs the logical
          snapshot. A lagging fixed voter validates and persists that native state before applying its
          retained committed tail. EPSN v1 remains readable.
        </p>
        <div className="verification-grid">
          <EvidenceCard label="Durable order" claim="Disk becomes authoritative before memory changes.">
            A post-fsync failure stops the live adapter; reopening the same journal recovers the checkpoint,
            proposal lookup, and digest without inventing another receipt.
          </EvidenceCard>
          <EvidenceCard
            label="Follower catch-up"
            claim="Native profile restore completes before the retained tail applies."
          >
            Catalog proves lagging-voter snapshot-plus-tail catch-up, while all five profiles force a
            checkpoint and restore automatically in their real three-voter restart tests.
          </EvidenceCard>
          <EvidenceCard label="Exact boundary" claim="This is a consensus checkpoint, not a backup.">
            V2 bounds exact-retry metadata to 1,024 records and 1 MiB, caps profile bytes at 4 MiB and the
            complete image at 6 MiB, and reclaims older journal generations. It is not a downloadable backup,
            PITR, dynamic membership, or production repair workflow.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="inspect" title="Inspect a local checkpoint">
        <CodeBlock label="Local checkpoint evidence" value={consensusCheckpoint} />
        <Note title="Local experimental surface">
          <code>checkpoint_index</code> and <code>retained_log_first_index</code> are voter-local facts. The
          trigger is explicit and unauthenticated on the diagnostic listener; do not expose it to an untrusted
          network.
        </Note>
      </Topic>
    </>
  );
}

export function ResourceGovernanceBody() {
  return (
    <>
      <Topic id="contract" title="Governance is managed desired state">
        <p>
          Every newly managed regional resource declares an owner, cost center, classification, and optional
          bounded custom tags. Environment remains authoritative in the fully qualified resource name, so it
          cannot drift from authorization or placement scope.
        </p>
        <div className="sdk-notes">
          <EvidenceCard label="Required" claim="New managed resources fail closed without governance.">
            Owner and cost center are canonical lower-case identifiers. Classification is exactly public,
            internal, confidential, or restricted. The <code>epoch.io/</code> tag prefix is reserved.
          </EvidenceCard>
          <EvidenceCard label="Generation fenced" claim="Metadata changes are real desired-state changes.">
            Ownership transfer, reclassification, cost-center changes, and tag changes require the current
            expected generation and participate in idempotency fingerprints.
          </EvidenceCard>
          <EvidenceCard label="Compatible" claim="Valid legacy state remains readable.">
            Existing Go registry and Rust catalog records without governance reopen unchanged. The stricter
            requirement applies when a new managed regional resource is accepted.
          </EvidenceCard>
        </div>
      </Topic>

      <Topic id="filter" title="Filter the authorized inventory">
        <p>
          All supplied filters use AND semantics. Repeat <code>tag=key=value</code> for exact tag matches.
          Canonical duplicate keys, invalid classifications, reserved prefixes, and oversized values are
          rejected instead of being ignored.
        </p>
        <CodeBlock label="Managed inventory query" value={governanceInventory} />
      </Topic>

      <Topic id="cost" title="Explain allocation drivers">
        <p>
          The Go browser BFF aggregates only resources that passed tenant authorization and the requested
          filters. Deterministically ordered rows report resource and desired-shard counts by cost center and
          classification. This is explainability metadata, not currency, usage metering, invoicing, or a
          billing ledger.
        </p>
      </Topic>

      <Topic id="recovery" title="Survive both control and data-plane recovery">
        <p>
          Go durably stores the canonical value and forwards it to the Rust regional catalog. Catalog command
          and snapshot version 3 preserve it through quorum replication. The container campaign compares the
          Go and Rust views before and after control-process <code>SIGKILL</code>, leader loss, and all-node
          same-volume reopen.
        </p>
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Guide"
            title="Complete governance contract"
            description="Validation, query, compatibility, recovery, and non-claims."
            href={`${repositoryDocsUrl}/RESOURCE_GOVERNANCE.md`}
          />
          <ReferenceCard
            eyebrow="Decision"
            title="ADR-0033"
            description="Why environment is not duplicated and aggregation follows authorization."
            href={`${repositoryDocsUrl}/adr/0033-resource-governance-and-cost-attribution.md`}
          />
        </div>
      </Topic>
    </>
  );
}

/* --------------------------------------------------------------------------
   Regional SDK guides — one shared shape, four workloads
   -------------------------------------------------------------------------- */

interface RegionalGuidePageProps {
  provisionLabel: string;
  provision: string;
  provisionTitle: string;
  provisionBody: ReactNode;
  guides: Record<LanguageId, RegionalGuide>;
  guarantees: ReactNode;
  extra?: ReactNode;
  boundary: ReactNode;
}

function RegionalGuideBody({
  provisionLabel,
  provision,
  provisionTitle,
  provisionBody,
  guides,
  guarantees,
  extra,
  boundary,
}: RegionalGuidePageProps) {
  return (
    <>
      <Step index={1} id="provision" title={provisionTitle}>
        {provisionBody}
        <CodeBlock label="Terminal A · regional nodes" value={regionalNodes} />
        <CodeBlock label="Terminal B · managed bridge" value={regionalControl} />
        <CodeBlock label={provisionLabel} value={provision} />
      </Step>

      <Step index={2} id="install" title="Prepare the SDK">
        <CodeTabs
          label="SDK setup"
          samples={regionalSamples(
            guides,
            (guide) => guide.setup,
            () => "Terminal · setup",
          )}
          collapsible={false}
        />
      </Step>

      <Step index={3} id="example" title="Run the example">
        <CodeTabs
          label="Regional example"
          samples={regionalSamples(
            guides,
            (guide) => guide.source,
            (guide) => guide.filename,
          )}
        />
        <CodeTabs
          label="Run"
          samples={regionalSamples(
            guides,
            (guide) => guide.run,
            () => "Terminal · run",
          )}
          collapsible={false}
        />
      </Step>

      <Topic id="guarantees" title="What the client guarantees">
        <div className="sdk-notes">{guarantees}</div>
      </Topic>

      {extra}

      <Topic id="boundary" title="Current boundary">
        {boundary}
      </Topic>
    </>
  );
}

export function RegionalStreamBody() {
  return (
    <RegionalGuideBody
      provisionTitle="Start the voters and provision three Stream shards"
      provisionBody={
        <p>
          The credentials below are public development fixtures. Use them only with this disposable local
          topology. The Go bridge is needed to create the resource; once materialized, the SDK data path
          remains available if that bridge stops.
        </p>
      }
      provisionLabel="Terminal C · provision"
      provision={regionalResource}
      guides={regionalLanguageGuides}
      guarantees={
        <>
          <EvidenceCard label="Key routing" claim="The server publishes one cross-language partitioner.">
            <code>fnv1a64_utf8_mod_n_v1</code> hashes the event key, or its ID when the key is empty. Go,
            Java, and Python calculate the same shard and report that logical partition in every receipt,
            record, checkpoint, retention observation, and status response.
          </EvidenceCard>
          <EvidenceCard label="Expansion race" claim="A keyed append pins the discovered generation.">
            If the target shard reports a different resource generation, the client fails before sending the
            record. It never silently remaps an uncertain mutation after the shard count changes. Ordinary
            bounded leader rediscovery still reuses the exact idempotency key.
          </EvidenceCard>
          <EvidenceCard label="Consistency" claim="Reads require a leader barrier.">
            Fetch, group fetch, lag, session, and retention observation explicitly request{" "}
            <code>linearizable</code>. They never fall back to a local stale read. A minority returns a
            retryable unavailability error.
          </EvidenceCard>
          <EvidenceCard label="Atomic batches" claim="Client-framed atomic batches preserve exact bytes.">
            Every SDK builds canonical <code>none</code> or gzip frames and accepts exact caller-produced LZ4,
            Snappy, or Zstd frames. One explicit shard receives all records as a single transition; retry
            reuses the same frame and idempotency key.
          </EvidenceCard>
          <EvidenceCard label="Consumer sessions" claim="Shard zero owns one durable membership generation.">
            Join, heartbeat, and leave replicate with the Stream. The shard-zero leader proposes expiry at the
            first replicated member deadline; explicit maintenance remains available. Lexically ordered
            members receive deterministic round-robin shard assignments that survive leader loss and full-node
            reopen. The examples above exercise this lifecycle.
          </EvidenceCard>
          <EvidenceCard
            label="Producer + transaction"
            claim="Epochs, sequences, records, and one offset commit share the tablet history."
          >
            Exact producer retries return their original positions and stale epochs are fenced. Pending
            records stay out of read-committed fetches; one bounded same-tablet commit exposes every record
            and can move one consumer checkpoint atomically.
          </EvidenceCard>
          <EvidenceCard
            label="Compaction + tier"
            claim="Immutable history remains checksum-verified and transparently readable."
          >
            Key compaction preserves the latest value and bounded tombstones. Tiering records an exact offset
            range, canonical bytes, and SHA-256; isolation-aware fetch merges verified historical objects with
            the hot log after restart.
          </EvidenceCard>
          <EvidenceCard
            label="Capture + replication"
            claim="Leader-owned export and source checkpoints are replicated state."
          >
            JSON Lines or JSON Array schedules retain their next offset and deadline, stop at pending
            transactions, and survive leader loss. Cross-cluster ingress requires contiguous source offsets,
            maps them to local positions, and rejects loops through this cluster.
          </EvidenceCard>
          <EvidenceCard
            label="Consumer + superstream"
            claim="Bounded delivery modes and deterministic logical merges state their scope."
          >
            Pull, shared push long poll, and consumer-identified dedicated long poll are strict 1 ms–30 second
            APIs. A superstream sorts independently linearizable named-member reads and explicitly does not
            claim an atomic cross-shard snapshot.
          </EvidenceCard>
          <EvidenceCard
            label="Automatic maintenance"
            claim="Only the current Raft leader owns each due timer."
          >
            Stream, Queue, Cache, and Event Bus publish pure earliest deadlines. A deterministic consensus
            proposal carries the exact due time, while authorized topology counters expose passes, due work,
            submissions, pending proposals, and errors.
          </EvidenceCard>
        </>
      }
      boundary={
        <>
          <p>
            Regional v1 now covers keyed append, batches, fenced producers, same-tablet transactions,
            compaction, immutable tier fetch, automatic open-format capture, replication ingress, partition
            advice, push/dedicated long poll, and logical superstreams in Go, Java, and Python. Each shard
            remains physical partition 0 internally. Cooperative revoke, cross-shard transactions, external
            cloud-object adapters, a two-region worker/RPO drill, throughput SLOs, and package-registry
            releases remain open.
          </p>
          <p>
            Read the complete method matrix, code examples, bounds, retry rules, and recovery model in the{" "}
            <a href={`${repositoryDocsUrl}/REGIONAL_STREAM_SDK.md`}>end-to-end Regional Stream SDK guide</a>.
          </p>
        </>
      }
    />
  );
}

export function RegionalQueueBody() {
  return (
    <RegionalGuideBody
      provisionTitle="Start the voters and provision the Queue"
      provisionBody={
        <p>
          Reuse the same disposable regional topology and development-only credentials. The Go bridge
          provisions <code>jobs</code>; the native data path then goes directly to the discovered Rust Queue
          leader.
        </p>
      }
      provisionLabel="Terminal C · provision"
      provision={regionalQueueResource}
      guides={regionalQueueLanguageGuides}
      guarantees={
        <>
          <EvidenceCard label="Lease safety" claim="Settlement is fenced twice.">
            Acquire declares a consumer epoch and credit window. Extend, acknowledge, release, nack, and
            reject require the opaque lease token returned by the replicated transition.
          </EvidenceCard>
          <EvidenceCard label="Unknown outcome" claim="Every mutation starts with caller-owned identity.">
            Enqueue through maintenance require an idempotency key. Rediscovery reuses the same key and
            payload, so an exact replay returns the committed receipt instead of duplicating work.
          </EvidenceCard>
          <EvidenceCard label="Observation" claim="Operational reads require a leader barrier.">
            Counts, flow, advanced state, correlations, forwarding outbox, mutation receipts, status, dead
            letters, and redrive history explicitly request <code>linearizable</code> and never silently
            downgrade to stale state.
          </EvidenceCard>
          <EvidenceCard label="FIFO sessions" claim="One renewable lock owns each message group.">
            Grouped messages are excluded from ordinary acquisition. The opaque session token binds the Queue
            incarnation, committed term, consumer epoch, generation, and deadline; selection for its owner is
            commit-order FIFO while unrelated sessions progress independently.
          </EvidenceCard>
          <EvidenceCard
            label="Capacity &amp; fairness"
            claim="Admission and dispatch are replicated decisions."
          >
            Count and byte ceilings apply one explicit overflow policy. Dedupe resolves before eviction;
            priority aging prevents permanent starvation; rate, burst, concurrency, and circuit state use
            committed time and survive recovery.
          </EvidenceCard>
          <EvidenceCard
            label="Deferred &amp; request/reply"
            claim="Hidden work remains exact and addressable."
          >
            A fenced consumer can defer a delivery and later receive that exact message ID. Correlation and
            reply metadata survive snapshots; a temporary reply destination is a managed Queue with idle
            expiry, not process-local state.
          </EvidenceCard>
          <EvidenceCard label="DLQ forwarding" claim="Target commit precedes source completion.">
            The source leader durably binds one exact Queue incarnation, enqueues with a stable source-history
            identity, then completes its outbox item. A crash retries the same target mutation; this is not a
            cross-tablet transaction.
          </EvidenceCard>
        </>
      }
      boundary={
        <p>
          Regional Queue v1 is a repository-local, single-partition beta. Native bidirectional receive,
          automatic prefetch, timer/throughput/fairness load evidence, dynamic placement, generated response
          models, cross-Queue transactions, and public package-registry releases remain open. Read the exact
          method matrix and limits in the{" "}
          <a href={`${repositoryDocsUrl}/REGIONAL_QUEUE_SDK.md`}>end-to-end Queue SDK guide</a>.
        </p>
      }
    />
  );
}

export function RegionalCacheBody() {
  return (
    <RegionalGuideBody
      provisionTitle="Start the voters and provision the Cache"
      provisionBody={
        <p>
          Reuse the disposable three-zone topology and development credentials. The Go bridge provisions{" "}
          <code>sessions</code> with LRU, memory/cold byte caps, and named quorum durability; application data
          then travels directly to the discovered Rust Cache leader.
        </p>
      }
      provisionLabel="Terminal C · provision"
      provision={regionalCacheResource}
      guides={regionalCacheLanguageGuides}
      guarantees={
        <>
          <EvidenceCard label="Strict values" claim="Seven kinds, one canonical wire contract.">
            Typed constructors cover string, blob, signed counter, hash, list, unique set, and finite sorted
            set. Invalid members, scores, integers, and transaction bounds fail before discovery.
          </EvidenceCard>
          <EvidenceCard
            label="Atomicity &amp; fencing"
            claim="Revision checks and lock guards survive leader loss."
          >
            CAS distinguishes exact version from missing-at-revision. Atomic batches preserve caller order and
            commit through one request and proposal, while guarded writes require the newest opaque lease
            token and expose a downstream fence.
          </EvidenceCard>
          <EvidenceCard
            label="Deterministic eviction"
            claim="Entry and byte admission produce the same victim everywhere."
          >
            Managed configuration reaches every voter. <code>Get</code> records LRU/LFU access exactly once;
            pure <code>Observe</code> never changes order. All-key and volatile LRU, LFU, random, and TTL
            admissions stage memory/cold byte accounting, eviction, and the write atomically. The selected
            policy is immutable resource configuration; workload-driven automatic policy switching is not
            currently claimed.
          </EvidenceCard>
          <EvidenceCard
            label="Deterministic expiry"
            claim="Reads stay pure; maintenance is a replicated command."
          >
            TTL never causes a hidden read mutation. The regional leader submits bounded maintenance at the
            earliest value or lock deadline; explicit maintenance remains available, and observation, lookup,
            and status explicitly request <code>linearizable</code>.
          </EvidenceCard>
          <EvidenceCard label="Recovery" claim="Backup, PITR, and changes share the replicated history.">
            A canonical bounded backup publishes its digest and restorable revision window. Restore is one
            checked consensus transition with fresh non-ABA versions, while the durable change cursor records
            mutations, expiry, eviction, and restore.
          </EvidenceCard>
          <EvidenceCard label="Advanced state" claim="Transforms and exact queries recover with the tablet.">
            Collection, bitmap, cardinality, Bloom, Cuckoo, geo, JSON-index, and vector-index operations are
            bounded state-machine transforms. Exact typed queries use the same leader barrier and canonical
            state.
          </EvidenceCard>
          <EvidenceCard
            label="Pipeline &amp; signals"
            claim="Atomic batch and multiplex are different contracts."
          >
            Atomic batch is all-or-nothing. Multiplex returns request-ordered outcomes for independently
            committed identities. Node-affine Pub/Sub is explicitly at-most-once; durable consumers use the
            change stream.
          </EvidenceCard>
          <EvidenceCard label="Cold class" claim="Cold reads use an fsynced local-file path.">
            Every voter synchronizes cold files after committed apply and integrity-checks them on read.
            Status exposes retained bytes and observed local-file microseconds as a disclosure—not an SLO or
            heap offload claim.
          </EvidenceCard>
        </>
      }
      boundary={
        <p>
          Regional Cache v1 is a repository-local, fixed-topology single-shard beta. Multi-shard routing and
          transactions, automatic client coalescing, RESP compatibility, generated response models, dynamic
          placement, production scale/SLO evidence, CRDTs, managed backup scheduling, and package-registry
          releases remain open.
        </p>
      }
    />
  );
}

export function RegionalBusBody() {
  return (
    <RegionalGuideBody
      provisionTitle="Start the voters and provision the Event Bus"
      provisionBody={
        <p>
          Reuse the disposable three-zone topology and development credentials. The Go bridge provisions{" "}
          <code>events</code>; application traffic then goes directly to the discovered Rust Event Bus leader.
        </p>
      }
      provisionLabel="Terminal C · provision"
      provision={regionalBusResource}
      guides={regionalBusLanguageGuides}
      guarantees={
        <>
          <EvidenceCard
            label="Routing &amp; retry"
            claim="Discovery preserves the exact caller-owned mutation."
          >
            Publish, subscription, integration, redrive, maintenance, and settlement calls retain the same
            idempotency key and body across one bounded leader rediscovery. A changed body is a conflict, not
            a second event.
          </EvidenceCard>
          <EvidenceCard
            label="Delivery fencing"
            claim="Policy is replicated; settlement requires the opaque lease token."
          >
            Pull subscriptions bind timeout, concurrency, attempts, backoff, jitter, age, rate/burst, and
            dead-letter retention. Acquire may long-poll for 30 seconds and returns a fenced delivery intent;
            settlement cannot use a stale lease.
          </EvidenceCard>
          <EvidenceCard
            label="Linearizable observation"
            claim="Query-shaped POST reads still require a leader barrier."
          >
            Archive replay, delivery query, integration state, mutation lookup, and status explicitly request{" "}
            <code>linearizable</code>. Maintenance advances retry, retention, or archive state through a
            replicated command.
          </EvidenceCard>
          <EvidenceCard label="Signed HTTPS" claim="The leader leases before external I/O.">
            Signed HTTP/webhook targets carry only a replicated key ID. The current Bus leader awaits the
            exact acquire receipt, sends one CloudEvents binary-mode request through public-address-only
            egress, then commits Ack, retry, or terminal rejection.
          </EvidenceCard>
          <EvidenceCard label="Epoch targets" claim="The target commit precedes the Bus acknowledgement.">
            Queue and keyed multi-shard Stream writes are automatic. The source lease pins the exact target
            generation, shard, tablet, and epoch; a stable destination proposal prevents a second target
            record when source settlement is uncertain.
          </EvidenceCard>
          <EvidenceCard label="Managed targets" claim="The leader leases before authenticated external I/O.">
            API destinations, endpoint pools, functions, and connectors emit binary or structured CloudEvents
            through public-only pinned egress. Endpoint failure and connector checkpoint state commit before
            failover or source settlement.
          </EvidenceCard>
          <EvidenceCard
            label="Integration recovery"
            claim="Registry semantics are checked, not only checksums."
          >
            Schemas, enrichment, MQTT state, connectors, catalog, endpoints, and functions are bounded to a 2
            MiB integration image and revalidated during native snapshot restore.
          </EvidenceCard>
        </>
      }
      extra={
        <>
          <Topic id="epoch-targets" title="Deliver directly to Epoch Queue and Stream">
            <p>
              Provision <code>jobs</code> and <code>orders</code> in the same namespace as the Bus, then
              create typed Queue and Stream subscriptions. Every regional node runs the scheduler, but only
              the current source Bus leader acts. No application dispatcher is required. Tune the scan with{" "}
              <code>EPOCH_REGIONAL_EPOCH_TARGET_DELIVERY_INTERVAL_MS</code> when the 100 ms default is not
              appropriate.
            </p>
            <CodeTabs
              label="Create native targets"
              samples={regionalSamples(
                epochTargetLanguageGuides,
                (guide) => guide.source,
                (guide) => guide.filename,
              )}
              collapsible={false}
            />
            <p>
              Queue binds shard <code>0</code>. Stream uses the same FNV-1a UTF-8 key router as direct SDK
              appends, with event ID fallback. Delivery query exposes the pinned destination coordinates as
              browser-safe strings after acquisition; clients cannot submit or replace that binding.
            </p>
            <Note title="Commit boundary">
              Epoch commits the destination enqueue or append before acknowledging the Bus record. The target
              proposal is stable across Bus attempts, but the two Raft-group commits are not one atomic
              cross-tablet transaction.
            </Note>
          </Topic>
          <Topic id="managed-targets" title="Deliver to an authenticated managed target">
            <p>
              Give every voter the same strict external secret-reference file. Replicated subscriptions carry
              only an API-key or OAuth reference. The source leader commits the exact lease, sends binary or
              structured CloudEvents with a stable idempotency key, then commits the observed outcome.
            </p>
            <CodeBlock label="Regional node configuration" value={regionalManagedTargetConfiguration} />
            <CodeTabs
              label="Create an OAuth API destination"
              samples={regionalSamples(
                managedTargetLanguageGuides,
                (guide) => guide.source,
                (guide) => guide.filename,
              )}
              collapsible={false}
            />
            <Note title="Egress boundary">
              Production targets require public HTTPS. DNS answers are validated and pinned, redirects and
              ambient proxies are disabled, and function/connector hosts must match their replicated
              allowlist. Private egress and secret hot reload are not part of this beta.
            </Note>
          </Topic>
          <Topic id="integrations" title="Commit and inspect integration state">
            <p>
              Schema registration, policy binding, removal, and explicit validation are typed in all three
              SDKs. Definitions are compiler-backed Avro, JSON Schema, or self-contained Protobuf. Producer
              validation is read-only advice; broker validation is enforced atomically by publish.
            </p>
            <CodeTabs
              label="Register, validate, and publish"
              samples={regionalSamples(
                schemaLifecycleLanguageGuides,
                (guide) => guide.source,
                (guide) => guide.filename,
              )}
              collapsible={false}
            />
            <Note title="Deterministic compiler boundary">
              JSON Schema external references and Protobuf imports are rejected, so validation performs no
              network or file access. Set <code>root_message</code> for multi-message Protobuf definitions.
              Advanced JSON Schema compatibility forms fail closed when compatibility cannot be proven.
            </Note>
            <p>
              Other integration families continue through one strict <code>apply_integration</code> tagged
              document: enrichment, function, connector/checkpoint/replay, MQTT session/retained/QoS, event
              catalog, and endpoint-health state. Go uses <code>Document</code>, Java uses{" "}
              <code>JsonNode</code>, and Python uses a <code>dict</code>.
            </p>
            <p>
              Call <code>IntegrationState</code>, <code>integrationState</code>, or{" "}
              <code>integration_state</code> for a linearizable view. The image is atomically capped at 2 MiB,
              and restore revalidates identities, revisions, references, connector receipts/checkpoints, MQTT
              state, endpoint URLs, canonical bytes, and digests.
            </p>
          </Topic>
          <Topic id="signed-webhooks" title="Receive and verify a signed webhook">
            <p>
              Give every voter the same external key set. Secret bytes never enter the subscription or Raft
              state; the target captures only <code>primary</code>. Normal delivery requires public HTTPS.
              Plain HTTP is restricted to an explicit loopback-only development switch.
            </p>
            <CodeBlock label="Regional node configuration" value={regionalWebhookConfiguration} />
            <CodeTabs
              label="Create the signed target"
              samples={regionalSamples(
                signedWebhookLanguageGuides,
                (guide) => guide.setup,
                (guide) => guide.filename,
              )}
              collapsible={false}
            />
            <p>
              Verify the exact raw body before decoding JSON. Enforce the timestamp window, then atomically
              claim <code>(delivery ID, attempt)</code> in a durable inbox before applying side effects. A
              valid signature authenticates the request; it does not make the receiver exactly once.
            </p>
            <CodeTabs
              label="Receiver verification"
              samples={regionalSamples(
                signedWebhookLanguageGuides,
                (guide) => guide.source,
                (guide) => guide.filename,
              )}
            />
            <CodeTabs
              label="Run the shared verifier tests"
              samples={regionalSamples(
                signedWebhookLanguageGuides,
                (guide) => guide.run,
                () => "Terminal · verify",
              )}
              collapsible={false}
            />
            <Note title="Outcome contract">
              Epoch acknowledges 2xx, retries 429/5xx and network failures, and terminally dead-letters other
              non-2xx responses. Redirects and ambient proxies are disabled; each request is capped by its
              replicated lease.
            </Note>
          </Topic>
        </>
      }
      boundary={
        <p>
          Regional Event Bus v1 is a repository-local, single-shard beta. Built-in execution covers Epoch
          Queue/Stream, signed HTTP/webhook, API destination, endpoint-pool, function, target/bidirectional
          connector targets, and checkpoint-coupled object, PostgreSQL, MySQL, and Kafka sources. An MQTT wire
          gateway, schema imports/external references, MQTT/CloudEvents protocol conformance, unsigned legacy
          HTTP execution, streaming push, private managed egress, secret hot reload, cross-shard ordering,
          fully typed integration/response models, and public package releases remain open.
        </p>
      }
    />
  );
}

/* --------------------------------------------------------------------------
   SDK reference
   -------------------------------------------------------------------------- */

export function SdkReferenceBody() {
  return (
    <>
      <Topic id="surface" title="Implemented operations">
        <div className="table-wrap sdk-surface-table">
          <table>
            <caption className="sr-only">Implemented SDK methods by language and workload</caption>
            <thead>
              <tr>
                <th scope="col">Area</th>
                <th scope="col">Go</th>
                <th scope="col">Java</th>
                <th scope="col">Python</th>
              </tr>
            </thead>
            <tbody>
              {sdkSurface.map((row) => (
                <tr key={row.area}>
                  <th scope="row">{row.area}</th>
                  <td>
                    <code>{row.go}</code>
                  </td>
                  <td>
                    <code>{row.java}</code>
                  </td>
                  <td>
                    <code>{row.python}</code>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </Topic>

      <Topic id="management-sdk" title="Management SDKs in beta.12">
        <p>
          The Go, Java, and Python <code>ManagementClient</code> implementations use generated resource
          messages over controller gRPC, normally port 8081. Configure an explicit endpoint allowlist and CA
          trust; TLS 1.3 supports optional client certificates. Plaintext is an explicit loopback-only
          development choice. Native profile clients are separate. The bounded Catalog fault matrix passed on
          three and five controllers. Production fault certification remains open. Python requires
          server-enforced TLS 1.3: its pinned gRPC API exposes CA and client-certificate trust, not a
          client-side minimum-version selector.
        </p>
        <p>
          Unary failover retains one deadline, the original token, and omitted/zero/nonzero generation
          presence. Only <code>UNAVAILABLE</code> advances to another configured controller. An error without
          a validated mutation receipt can leave the outcome unknown: resolve the original token and exact
          resource set before choosing another write. Desired acceptance is not readiness.
        </p>
        <p>
          Watch pages require processing and durable application checkpointing before acknowledging the exact{" "}
          <code>NextCursor</code>. Empty filtered pages also advance the scanned checkpoint. A watch preserves
          filters, has a fixed endpoint budget, returns stale cursors for reconciliation, and never silently
          resets to zero. Public inventory currently returns at most 100 resources without continuation
          paging.
        </p>
        <Note title="Not a live Catalog quickstart">
          These exact seven-method examples compile in Go/Java and pass strict Python typing. Their
          generated-wire fixtures run over TLS 1.3/mTLS, including all Python calls against a TLS-1.3-only Go
          server. Separate tests exercise the public clients through live Catalog failures. Do not run the
          example against a production resource.
        </Note>
        <CodeBlock label="Go · management_example_test.go" value={goManagementExample} />
        <CodeBlock label="Python · management.py (compile-only)" value={pythonManagementExample} />
        <CodeBlock label="Java · ManagementExample.java (compile-only)" value={javaManagementExample} />
        <CodeBlock
          label="Terminal · verify the client contracts"
          value={
            "python -m pip install 'sdk/python[management,management-dev]'\nPYTHONPATH=sdk/python/src python -m unittest discover -s sdk/python/tests -v\nEPOCH_PYTHON_MANAGEMENT_PROBE=python go test -race ./sdk/go/epoch -run TestManagement -count=1\ngo vet ./sdk/go/epoch"
          }
        />
        <p>
          Read the <a href={`${repositoryDocsUrl}/MANAGEMENT_SDK.md`}>full management SDK guide</a> for trust
          configuration, unknown-outcome handling, generated result models, watch acknowledgement, and the
          remaining delivery boundaries.
        </p>
      </Topic>

      <Topic id="conventions" title="Conventions">
        <div className="sdk-notes">
          <EvidenceCard label="Configuration" claim="Defaults stay explicit.">
            Go exposes <code>Default*Config</code>, Java exposes <code>*.defaults()</code>, and Python uses
            typed keyword defaults. Set <code>EPOCH_URL</code> in the walkthrough to select a node. Regional
            clients instead take all configured voter endpoints plus a bearer token.
          </EvidenceCard>
          <EvidenceCard label="Failures" claim="Inspect the typed API error.">
            Read status, code, detail, body, and retry classification. A transport-retryable error can still
            leave a mutation outcome unknown.
          </EvidenceCard>
          <EvidenceCard label="Control" claim="The server owns semantic validation.">
            Client-side checks improve feedback but do not replace server validation. Go also accepts a
            context for per-call cancellation and deadlines. Standalone helpers keep their local contract;{" "}
            <code>RegionalStreamClient</code>, <code>RegionalQueueClient</code>, and{" "}
            <code>RegionalCacheClient</code> are the explicit replicated alternatives.
          </EvidenceCard>
        </div>
      </Topic>
    </>
  );
}

/* --------------------------------------------------------------------------
   Protocol compatibility
   -------------------------------------------------------------------------- */

const compatibilityGatewayRun = `cargo run -p epoch-compat -- \\
  --endpoints http://127.0.0.1:7601 \\
  --token epoch-dev-admin-v1 \\
  --redis-cache sessions \\
  --redis-password local-redis-password \\
  --kafka-advertised-host 127.0.0.1 \\
  --amqp-topology-cache sessions \\
  --amqp-username epoch \\
  --amqp-password local-amqp-password`;

const compatibilityRedisPython = `import redis

client = redis.Redis(
    host="127.0.0.1",
    port=6379,
    password="local-redis-password",
    protocol=3,
    decode_responses=False,
)

client.set(b"session:42", b"binary\\x00value", px=30_000, nx=True)
assert client.get(b"session:42") == b"binary\\x00value"
assert client.incrby("requests", 5) == 5
client.mset({"profile:42:name": "Ada", "profile:42:stage": "beta"})
assert client.msetnx({"new:one": "1", "new:two": "2"}) is True
assert client.hset("profile:42", mapping={"name": "Ada", "stage": "beta"}) == 2
assert client.zadd("ranking", {"ada": 1.5, "grace": 0.5}) == 2

with client.pipeline(transaction=True) as transaction:
    transaction.watch("profile:42:stage")
    transaction.multi()
    transaction.set("profile:42:stage", "ready")
    transaction.incr("profile:42:revision")
    transaction.execute()

entry_id = client.xadd("events", {b"type": b"order.created", b"body": b"binary\\x00value"})
assert client.xrange("events", min=entry_id, max=entry_id)`;

const compatibilityKafkaProducerJava = `var properties = new java.util.HashMap<String, Object>();
properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
properties.put(ProducerConfig.ACKS_CONFIG, "all");

try (var producer = new KafkaProducer<byte[], byte[]>(properties)) {
  producer.send(new ProducerRecord<>("events", 0, "order-42".getBytes(), "created".getBytes())).get();
}`;

const compatibilityKafkaJava = `var properties = new java.util.HashMap<String, Object>();
properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
properties.put(ConsumerConfig.GROUP_ID_CONFIG, "billing");
properties.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "billing-worker-a");
properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

try (var consumer = new KafkaConsumer<byte[], byte[]>(properties)) {
  consumer.subscribe(java.util.List.of("events"));
  var records = consumer.poll(java.time.Duration.ofSeconds(1));
  records.forEach(record -> System.out.println(record.offset()));
  consumer.commitSync();
}`;

const compatibilityAmqpJava = `var factory = new ConnectionFactory();
factory.setHost("127.0.0.1");
factory.setPort(5672);
factory.setUsername("epoch");
factory.setPassword("local-amqp-password");

try (var connection = factory.newConnection(); var channel = connection.createChannel()) {
  channel.queueDeclare("failed-jobs", true, false, false, java.util.Map.of());
  channel.exchangeDeclare("epoch.dead.topic", "topic", true, false, java.util.Map.of());
  channel.queueBind("failed-jobs", "epoch.dead.topic", "failed.#");
  channel.queueDeclare("jobs", true, false, false, java.util.Map.of(
    "x-dead-letter-exchange", "epoch.dead.topic",
    "x-dead-letter-routing-key", "failed.jobs"));
  channel.exchangeDeclare("epoch.events", "topic", false, false, java.util.Map.of());
  channel.queueBind("jobs", "epoch.events", "orders.*");
  channel.confirmSelect();
  var properties = new AMQP.BasicProperties.Builder().expiration("30000").build();
  channel.basicPublish(
    "epoch.events", "orders.created", true, properties,
    "work".getBytes(java.nio.charset.StandardCharsets.UTF_8));
  channel.waitForConfirmsOrDie(5_000);
  channel.basicQos(16);
  channel.basicConsume("jobs", false, (tag, delivery) ->
    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false), tag -> {});
}`;

const compatibilityScan = `# compatibility-usage.txt
redis SET NX PX
redis EVAL
kafka Produce 9
kafka JoinGroup 9
amqp basic.publish
amqp tx.commit

# Emit epoch.compatibility-scan/v1 JSON and reject known blockers.
cargo run -p epoch-compat -- scan \\
  --format json \\
  --fail-on unsupported \\
  compatibility-usage.txt > compatibility-report.json`;

export function ProtocolCompatibilityBody() {
  return (
    <>
      <Note title="Partial compatibility, stated precisely">
        The gateway does not claim full Redis, Kafka, or RabbitMQ parity. It advertises only implemented Kafka
        APIs, bounds every parser and connection pool, and maps successful writes to native replicated Epoch
        mutations. CI pins Redis CLI 8.8.2, Kafka Java 4.3.2, and RabbitMQ Java 5.37.0 as conformance targets
        on their supported paths. The upgraded RabbitMQ client requires fresh fixture and production-image
        regional evidence before promotion; previous-client captures do not certify it.
      </Note>

      <Topic id="run" title="Run the gateway">
        <p>
          First provision <code>sessions</code> as a Cache, <code>events</code> as a Stream, and{" "}
          <code>jobs</code> as a Queue in <code>acme/shop/dev/core</code>. Then start all three listeners from
          one gateway process. Durable AMQP topology and Redis Streams group ledgers use the configured Cache;
          select quorum durability and restrict direct native writes. AMQP topology may use a dedicated Cache.
        </p>
        <CodeBlock label="shell" value={compatibilityGatewayRun} />
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th scope="col">Listener</th>
                <th scope="col">Default</th>
                <th scope="col">Native resource</th>
                <th scope="col">Conformance target</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <th scope="row">Redis RESP2/RESP3</th>
                <td>
                  <code>6379</code>
                </td>
                <td>Configured Cache</td>
                <td>Redis CLI 8.8.2</td>
              </tr>
              <tr>
                <th scope="row">Kafka broker protocol</th>
                <td>
                  <code>9092</code>
                </td>
                <td>Topic → Stream</td>
                <td>Apache Kafka Java 4.3.2</td>
              </tr>
              <tr>
                <th scope="row">AMQP 0-9-1</th>
                <td>
                  <code>5672</code>
                </td>
                <td>Queue → Queue</td>
                <td>RabbitMQ Java 5.37.0</td>
              </tr>
            </tbody>
          </table>
        </div>
      </Topic>

      <Topic id="redis" title="Redis / RESP2 and RESP3">
        <p>
          Supported today: connection negotiation and authentication, binary-safe strings, conditional{" "}
          <code>SET</code>, multi-get/set, deletion and existence, signed counters, TTL/PTTL, expire and
          persist, pipelining, bounded transactions, Pub/Sub, Streams, and client setup commands used by
          current SDKs.
        </p>
        <p>
          <code>SET ... GET</code> returns the previous value from the same fenced mutation. A non-string
          source returns <code>WRONGTYPE</code> without being replaced; repeated write contention is bounded
          and returns a retryable error.
        </p>
        <p>
          Hashes, lists, sets, and sorted sets retain TTL and storage class. <code>MULTI</code>/
          <code>EXEC</code>
          commits up to 128 commands and keys atomically; <code>WATCH</code> observes key versions, not
          unrelated shard writes. Pub/Sub is node-local, at-most-once, and non-replayable. Streams stores
          binary fields in native Stream shard 0 and durable group/pending state in the configured Cache.
          Lua/functions, stream trim/claim, cluster mode, and modules remain unsupported. The{" "}
          <code>__epoch:</code> metadata namespace is inaccessible through Redis commands.
        </p>
        <CodeBlock label="python · redis-py" value={compatibilityRedisPython} />
      </Topic>

      <Topic id="kafka" title="Apache Kafka producer and classic consumer groups">
        <p>
          Produce, Fetch, Metadata, ListOffsets, ApiVersions, InitProducerId, FindCoordinator, JoinGroup,
          SyncGroup, Heartbeat, LeaveGroup, OffsetCommit, and OffsetFetch are implemented. gzip, Snappy, LZ4,
          and Zstd batches translate into native Stream records while keys, nullable values, timestamps, and
          headers round-trip.
        </p>
        <p>
          Each Produce partition is submitted as one canonical native batch and becomes visible atomically. It
          must contain 1–1,000 records, remain within 4 MiB after bounded decompression, and fit the native
          360 KiB compressed proposal boundary.
        </p>
        <p>
          Producer CreateTime, null keys and values, and ordered duplicate/nullable headers survive native
          storage and recovery. New records use a v2 header envelope; legacy maps remain readable, but
          downgrading the gateway after writing v2 records is unsupported.
        </p>
        <p>
          Manual assignment and classic <code>subscribe()</code> groups are supported for one existing Stream
          per member with the <code>range</code> protocol. Replicated native sessions assign any configured
          shard count, SyncGroup claims ownership, and commits are member/generation fenced. A bounded
          <code>group.instance.id</code> reuses the same native identity and is checked by join, sync,
          heartbeat, commit, and leave. Non-transactional idempotent producers use one sequence-fenced native
          batch and resolve exact retry to the original offset. Simultaneous duplicate-owner fencing,
          multi-topic, regex, cooperative and new consumer-group protocols remain unsupported, as do Kafka
          transactions/control batches, admin mutations, SASL, ACLs, auto-creation, and timestamp offset
          lookup.
        </p>
        <CodeBlock label="java · idempotent KafkaProducer" value={compatibilityKafkaProducerJava} />
        <CodeBlock label="java · KafkaConsumer" value={compatibilityKafkaJava} />
      </Topic>

      <Topic id="amqp" title="RabbitMQ / AMQP 0-9-1">
        <p>
          Existing Queue declaration, direct/fanout/topic/headers exchanges, durable Cache-backed topology,
          multi-queue bindings, bind/unbind and exchange deletion, publish, mandatory returns, per-message
          expiration, confirms, push consumers, basic.get, prefetch, automatic/manual acknowledgement,
          nack/reject, cancellation, heartbeats, and content/correlation/reply/string-header metadata are
          implemented.
        </p>
        <p>
          Native Queue capacity and retry limits remain authoritative. Headers bindings accept bounded string
          criteria with <code>x-match=all|any</code>. Requeue consumes a delivery attempt. A committed native
          rejection is never publisher-confirmed, even when its HTTP response is successful.
        </p>
        <p>
          A Queue may declare a default or named DLX route that resolves to exactly its provisioned native
          dead-letter target. Reject/nack without requeue is forwarded by the replicated Queue outbox;
          expiration is removed and bounded <code>x-death</code> plus first/last-death metadata is added.
          Durable declarations survive independent gateway state through the configured Cache. Arbitrary DLX
          fanout, AMQP 1.0, auto-delete exchanges, server-named queues, general policies/non-string headers,
          immediate publishing, transactions, and RabbitMQ plugins remain unsupported.
        </p>
        <CodeBlock label="java · RabbitMQ client" value={compatibilityAmqpJava} />
      </Topic>

      <Topic id="recovery-evidence" title="Real regional recovery checks">
        <p>
          The regional campaign runs the pinned clients through production gateway and node images. It
          replaces the gateway, kills each profile&apos;s leader, and reopens all voter volumes after SIGKILL,
          checking Cache state, Redis transactions, structured collections, live Pub/Sub, durable
          Streams-group state, Kafka codecs, consumer groups, checkpoints and idempotent sequencing, plus AMQP
          durable topology, topic/headers routing, named-DLX delivery with <code>x-death</code>, lease
          redelivery, acknowledgements, and capacity refusal. The current production-image candidate passes
          all 21 local checks with separate Cache/Stream/Queue leader and term transitions. This verifies the
          documented subset, not full broker parity or production SLOs; protected CI remains required for
          promotion.
        </p>
        <CodeBlock
          label="shell · prebuilt node and gateway images"
          value={`EPOCH_REGIONAL_USE_EXISTING_IMAGE=1 \\
EPOCH_COMPAT_ARTIFACT_DIR=/tmp/epoch-protocol-regional \\
make test-protocol-regional`}
        />
      </Topic>

      <Topic id="migration-scan" title="Scan before cutover">
        <p>
          Feed <code>epoch-compat scan</code> a newline-delimited feature manifest before changing client
          endpoints. It reports supported, partial, unknown, and unsupported uses with their source lines and
          can fail CI at the threshold your migration requires.
        </p>
        <CodeBlock label="text + shell" value={compatibilityScan} />
        <p>
          Kafka entries include an API version; Redis entries may name relevant options. The scanner is
          conservative and read-only—it assesses a declared manifest and does not capture production traffic
          or prove workload semantics.
        </p>
      </Topic>

      <Topic id="security" title="Security and operating boundary">
        <p>
          <code>EPOCH_COMPAT_TOKEN</code> is the gateway&apos;s scoped backend identity. Redis authentication
          is optional, AMQP uses PLAIN, and the initial Kafka listener has no SASL support. Keep listeners
          private or terminate TLS and client identity at an ingress/proxy. Direct public exposure is not
          supported. The backend token and AMQP password are required at startup and have no embedded
          defaults.
        </p>
        <p>
          Frames are capped at 8 MiB, message bodies and cumulative Kafka decompression at 4 MiB, logical
          request items at 1,024, and connections at 1,024 by default. Kafka record counts are preflighted and
          Zstandard windows are bounded. Performance parity is not claimed by this beta slice.
        </p>
        <p className="docs-nextstep">
          See the{" "}
          <a href={`${repositoryDocsUrl}/PROTOCOL_COMPATIBILITY.md`} target="_blank" rel="noreferrer">
            complete command/API matrix and end-to-end client examples ↗
          </a>
        </p>
      </Topic>
    </>
  );
}

/* --------------------------------------------------------------------------
   Design reference
   -------------------------------------------------------------------------- */

export function ReferenceBody() {
  return (
    <>
      <Topic id="contracts" title="Core contracts">
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Surface"
            title="API contracts"
            description="Routes, envelopes, errors, pagination, health, and the implemented beta slice."
            href={`${repositoryDocsUrl}/API_CONTRACTS.md`}
          />
          <ReferenceCard
            eyebrow="Behavior"
            title="Semantics"
            description="Ordering, durability, acknowledgement, time, replay, and failure meaning."
            href={`${repositoryDocsUrl}/SEMANTICS.md`}
          />
          <ReferenceCard
            eyebrow="Evidence"
            title="Testing strategy"
            description="Restart, corruption, history, integration, and release evidence expectations."
            href={`${repositoryDocsUrl}/TESTING.md`}
          />
          <ReferenceCard
            eyebrow="Delivery"
            title="Delivery checklist"
            description="Table-based program gates, current core work, pull-request requirements, and release readiness."
            href={`${repositoryDocsUrl}/DELIVERY_CHECKLIST.md`}
          />
        </div>
      </Topic>

      <Topic id="sdk-contracts" title="SDK contracts">
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="SDK contract"
            title="Regional Stream SDK"
            description="Fully qualified v1 routes, leader discovery, generation/tablet fencing, idempotent retry, linearizable reads, and three-language examples."
            href={`${repositoryDocsUrl}/REGIONAL_STREAM_SDK.md`}
          />
          <ReferenceCard
            eyebrow="SDK contract"
            title="Regional Queue SDK"
            description="Complete Queue lifecycle, leader discovery, generation/tablet fencing, exact mutation replay, linearizable reads, and three-language examples."
            href={`${repositoryDocsUrl}/REGIONAL_QUEUE_SDK.md`}
          />
          <ReferenceCard
            eyebrow="SDK contract"
            title="Regional Cache SDK"
            description="Strict and advanced state, byte/cold admission, atomic batch and multiplex, locks, changes, backup/PITR, lossy Pub/Sub, exact retry, and three-language examples."
            href={`${repositoryDocsUrl}/REGIONAL_CACHE_SDK.md`}
          />
          <ReferenceCard
            eyebrow="SDK contract"
            title="Regional Event Bus SDK"
            description="Long poll, rate/retention/redrive, schemas and connectors, authenticated managed targets, recovery semantics, and end-to-end three-language examples."
            href={`${repositoryDocsUrl}/REGIONAL_EVENT_BUS_SDK.md`}
          />
        </div>
      </Topic>

      <Topic id="runtime" title="Runtime and recovery">
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Regional runtime"
            title="Multi-tablet operations"
            description="Catalog authority, topology/capacity admission, fenced routes, quorum-confirmed reads, recovery campaign, and explicit non-claims."
            href={`${repositoryDocsUrl}/REGIONAL_RUNTIME.md`}
          />
          <ReferenceCard
            eyebrow="Consistency"
            title="Quorum read barriers"
            description="Safe ReadIndex admission, majority and local-apply completion, explicit stale opt-in, timeout behavior, and non-claims."
            href={`${repositoryDocsUrl}/adr/0013-quorum-read-barriers.md`}
          />
          <ReferenceCard
            eyebrow="Recovery core"
            title="Consensus checkpoints"
            description="EPSN v1/v2 bytes, native profile restore, bounded retry history, physical reclamation, lagging-voter catch-up, checkpoint-plus-tail reopen, and exact non-claims."
            href={`${repositoryDocsUrl}/CONSENSUS_CHECKPOINTS.md`}
          />
          <ReferenceCard
            eyebrow="Recovery design"
            title="Native checkpoints and reclamation"
            description="Profile ownership, rolling digest and retry bounds, durable ordering, atomic EPRS replacement, required evidence, and backup/PITR non-claims."
            href={`${repositoryDocsUrl}/adr/0022-profile-native-checkpoints-and-physical-reclamation.md`}
          />
          <ReferenceCard
            eyebrow="Automatic recovery"
            title="Every voter bounds its local journal"
            description="Actor-atomic applied-growth policy, catalog and profile scheduling, per-group topology evidence, all-voter compaction, and backup/PITR non-claims."
            href={`${repositoryDocsUrl}/adr/0028-automatic-regional-consensus-checkpoints.md`}
          />
          <ReferenceCard
            eyebrow="Regional timers"
            title="Leader-owned automatic maintenance"
            description="Pure profile deadlines, current-leader proposal ownership, exact due-time commands, deterministic retry identity, topology counters, recovery proof, and operational non-claims."
            href={`${repositoryDocsUrl}/adr/0027-regional-leader-maintenance.md`}
          />
        </div>
      </Topic>

      <Topic id="stream-design" title="Stream design decisions">
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Cluster core"
            title="Experimental Stream tablet"
            description="Typed single and bounded compressed-batch commands, fixed-voter majority, correlated offsets, failover, idempotency, and all-voter recovery."
            href={`${repositoryDocsUrl}/STREAM_TABLET.md`}
          />
          <ReferenceCard
            eyebrow="Stream design"
            title="Batch compression decision"
            description="Canonical framing, all required codecs, atomicity, decompression limits, compatibility rules, and stable-native non-claims."
            href={`${repositoryDocsUrl}/adr/0015-stream-batch-compression.md`}
          />
          <ReferenceCard
            eyebrow="SDK batch design"
            title="Regional atomic batch clients"
            description="Canonical none/gzip encoders, exact caller frames for every required codec, fenced routing, exact retry identity, and explicit streaming non-claims."
            href={`${repositoryDocsUrl}/adr/0026-regional-stream-batch-sdks.md`}
          />
          <ReferenceCard
            eyebrow="Consumer groups"
            title="Replicated checkpoint decision"
            description="Next-offset commit/reset, caller-generation owner fencing, committed rejection, lag/replay routes, recovery evidence, and coordinator/SDK non-claims."
            href={`${repositoryDocsUrl}/adr/0016-stream-consumer-group-checkpoints.md`}
          />
          <ReferenceCard
            eyebrow="Stream retention"
            title="Replicated time and size retention"
            description="Canonical byte accounting, inclusive age boundaries, combined policies, committed maintenance, checkpoint interaction, SDK routes, recovery evidence, and explicit non-claims."
            href={`${repositoryDocsUrl}/adr/0023-stream-retention-policies.md`}
          />
          <ReferenceCard
            eyebrow="Stream routing"
            title="Multi-shard key routing"
            description="Logical-to-physical partition identity, versioned FNV-1a UTF-8 vectors, generation-pinned keyed append, compatibility, recovery evidence, and online-expansion non-claims."
            href={`${repositoryDocsUrl}/adr/0024-stream-multishard-key-routing.md`}
          />
          <ReferenceCard
            eyebrow="Consumer sessions"
            title="Replicated membership and assignment"
            description="Shard-zero authority, bounded join/heartbeat/leave, monotonic generations and deadlines, deterministic assignment, checkpoint recovery, SDK routes, and atomic-handoff non-claims."
            href={`${repositoryDocsUrl}/adr/0025-stream-consumer-sessions.md`}
          />
          <ReferenceCard
            eyebrow="Fenced consumption"
            title="Claim, revalidate, then consume"
            description="Monotonic per-shard session claims, offset-preserving owner fences, bounded pull credit, SDK assignment revalidation, recovery evidence, and cross-shard atomicity non-claims."
            href={`${repositoryDocsUrl}/adr/0029-stream-session-fenced-consumption.md`}
          />
          <ReferenceCard
            eyebrow="Stream completion"
            title="Replicated Stream state services"
            description="Producer fencing, same-tablet transactions, compaction and tiering, automatic capture, replication ingress, deterministic superstreams, recovery, and exact non-claims."
            href={`${repositoryDocsUrl}/adr/0035-stream-state-services.md`}
          />
        </div>
      </Topic>

      <Topic id="workload-design" title="Queue, Cache, and Event Bus design decisions">
        <div className="reference-grid">
          <ReferenceCard
            eyebrow="Queue tablet"
            title="Experimental replicated Queue"
            description="Typed mutations, fenced leases and sessions, bounded admission/dispatch, defer/correlation, crash-safe DLQ forwarding, and all-voter recovery."
            href={`${repositoryDocsUrl}/QUEUE_TABLET.md`}
          />
          <ReferenceCard
            eyebrow="Flow control"
            title="Queue credit and in-flight windows"
            description="Atomic grant semantics, cross-epoch consumer accounting, command compatibility, flow evidence, and streaming non-claims."
            href={`${repositoryDocsUrl}/adr/0014-queue-consumer-credit.md`}
          />
          <ReferenceCard
            eyebrow="Queue design"
            title="Regional Queue routing decision"
            description="Native v1 route shape, shared discovery and retry contract, lease-token handling, authorization, recovery evidence, and explicit beta boundaries."
            href={`${repositoryDocsUrl}/adr/0018-regional-queue-v1-and-sdk-routing.md`}
          />
          <ReferenceCard
            eyebrow="Queue completion"
            title="Replicated Queue state services"
            description="Count/byte overflow, idle expiry, FIFO sessions, priority aging, dispatch breaker, deferred/request-reply state, crash-safe DLQ forwarding, and compatibility."
            href={`${repositoryDocsUrl}/adr/0036-queue-state-services.md`}
          />
          <ReferenceCard
            eyebrow="Cache design"
            title="Regional Cache routing decision"
            description="Native v1 route shape, strict values and mutations, CAS/transaction/expiry/lock semantics, shared retry contract, and beta boundaries."
            href={`${repositoryDocsUrl}/adr/0019-regional-cache-v1-and-sdk-routing.md`}
          />
          <ReferenceCard
            eyebrow="Cache eviction"
            title="Committed access and atomic batches"
            description="Managed policy materialization, deterministic all-key/volatile victim selection, pure observation, one-request atomic batching, snapshot compatibility, and throughput non-claims."
            href={`${repositoryDocsUrl}/adr/0032-regional-cache-eviction-and-access-batches.md`}
          />
          <ReferenceCard
            eyebrow="Cache completion"
            title="State services and cold read tier"
            description="Typed transforms and queries, byte admission, named durability, change history, backup/PITR, non-atomic multiplex, lossy Pub/Sub, fsynced cold reads, and exact non-claims."
            href={`${repositoryDocsUrl}/adr/0034-cache-state-services-and-cold-read-tier.md`}
          />
          <ReferenceCard
            eyebrow="Event Bus design"
            title="Regional Event Bus routing decision"
            description="Native v1 route shape, complete pull-delivery lifecycle, subscription policy, shared retry contract, recovery evidence, and target boundaries."
            href={`${repositoryDocsUrl}/adr/0020-regional-event-bus-v1-and-sdk-routing.md`}
          />
          <ReferenceCard
            eyebrow="Webhook security"
            title="Leader-owned signed webhook delivery"
            description="Lease-before-I/O ordering, CloudEvents binary mode, exact-body HMAC, key rotation, receiver replay identity, public-only egress, and recovery evidence."
            href={`${repositoryDocsUrl}/adr/0030-leader-owned-signed-webhook-delivery.md`}
          />
          <ReferenceCard
            eyebrow="Cross-profile delivery"
            title="Leader-owned Epoch Queue and Stream targets"
            description="Pinned destination generations, shared Stream key routing, stable target idempotency, cross-group forwarding, recovery, and non-atomic transaction boundaries."
            href={`${repositoryDocsUrl}/adr/0031-leader-owned-epoch-target-delivery.md`}
          />
          <ReferenceCard
            eyebrow="Event integration"
            title="Replicated integrations and managed delivery"
            description="Schemas, enrichment, MQTT state, connectors/checkpoints, endpoint routing, secret references, safe leader-owned egress, snapshot admission, recovery, and non-claims."
            href={`${repositoryDocsUrl}/adr/0037-event-integration-platform.md`}
          />
          <ReferenceCard
            eyebrow="Cache tablet"
            title="Experimental replicated Cache"
            description="Typed state, deterministic byte admission, atomic and multiplex mutations, changes, backup/PITR, Pub/Sub, cold reads, failover, and exact EPRS replay."
            href={`${repositoryDocsUrl}/CACHE_TABLET.md`}
          />
          <ReferenceCard
            eyebrow="Bus tablet"
            title="Experimental replicated Event Bus"
            description="Replicated ingress/integrations, rate and retention, outbox leases, managed target execution, archive replay, failover, and EPRS recovery."
            href={`${repositoryDocsUrl}/BUS_TABLET.md`}
          />
          <ReferenceCard
            eyebrow="Release"
            title="v0.2.0-beta.12 release notes"
            description="Replicated management metadata, lease-fenced control replicas, atomic managed lifecycle, durable operations, upgrade guidance, and explicit beta limits."
            href={`${repositoryDocsUrl}/releases/v0.2.0-beta.12.md`}
          />
        </div>
      </Topic>
    </>
  );
}
