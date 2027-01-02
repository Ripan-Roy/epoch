#!/usr/bin/env python3
"""Three-container regional catalog and multi-tablet fault campaign."""

from __future__ import annotations

import hashlib
import json
import importlib
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from managed_create import matches_create


REPO_ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = REPO_ROOT / "deploy/compose/docker-compose.regional.yml"
NODES = (1, 2, 3)
FENCE_HEADERS = {
    "x-epoch-resource-generation": "1",
    "x-epoch-tablet-epoch": "1",
}
LOCAL_STALE_FENCE_HEADERS = {
    **FENCE_HEADERS,
    "x-epoch-read-consistency": "local_stale",
}
TIMEOUT_SECONDS = 30.0
RECOVERY_TIMEOUT_SECONDS = 90.0
ADMIN_TOKEN = "epoch-dev-admin-v1"
CONTROL_TOKEN = "epoch-dev-control-v1"
AUTH_POLICY_PATH = REPO_ROOT / "spec/auth/bootstrap-policy-v1.example.json"
RESULT_SCHEMA = "epoch.regional-runtime.evidence/v2"
RESULT_FAULTS = (
    "control_sigkill",
    "stream_leader_sigkill",
    "queue_leader_sigkill",
    "advanced_queue_leader_sigkill",
    "cache_leader_sigkill",
    "event_bus_leader_sigkill",
    "all_voter_sigkill_reopen",
)
RESULT_INVARIANTS = (
    "authorization_audit_chain_verified",
    "authorization_audit_reopened",
    "catalog_consensus_recovered",
    "profile_state_converged",
    "managed_intent_replayed",
    "leadership_terms_advanced",
    "idempotent_retries_preserved",
    "automatic_checkpoints_reopened",
)


@dataclass(frozen=True)
class Resource:
    kind: str
    name: str

    @property
    def route_path(self) -> str:
        return self.route_path_for(0)

    def route_path_for(self, shard: int) -> str:
        return (
            "/experimental/v1/regional/resources/"
            f"acme/shop/dev/core/{self.kind}/{self.name}/shards/{shard}"
        )

    @property
    def catalog_path(self) -> str:
        return (
            "/experimental/v1/regional/catalog/resources/"
            f"acme/shop/dev/core/{self.kind}/{self.name}"
        )


RESOURCES = (
    Resource("stream", "orders"),
    Resource("stream", "advanced-orders"),
    Resource("cache", "sessions"),
    Resource("queue", "jobs"),
    Resource("queue", "failed-jobs"),
    Resource("queue", "advanced-jobs"),
    Resource("event-bus", "events"),
)
MANAGED_RESOURCE = Resource("stream", "managed-orders")
MANAGED_STREAM_SHARDS = 3
CAPACITY_REJECTED_RESOURCE = Resource("stream", "too-many-shards")
ADVANCED_STREAM = next(
    resource for resource in RESOURCES if resource.name == "advanced-orders"
)
ADVANCED_QUEUE = next(
    resource for resource in RESOURCES if resource.name == "advanced-jobs"
)
FAILED_QUEUE = next(
    resource for resource in RESOURCES if resource.name == "failed-jobs"
)


@dataclass(frozen=True)
class HttpResponse:
    status: int
    document: dict[str, Any]
    headers: dict[str, str]


# A closed discovery socket is not an OS reservation. Remember all ports handed
# out by this campaign process so the kernel cannot return a previous controller
# or voter port before that child starts listening. The TCP port space bounds
# this registry; it is shared across allocation calls and serialized threads.
_allocated_ports: set[int] = set()
_port_allocation_lock = threading.Lock()


def allocate_ports(count: int) -> list[int]:
    if count < 0:
        raise ValueError("port count must be nonnegative")
    with _port_allocation_lock:
        if count + len(_allocated_ports) > 65_535:
            raise RuntimeError("not enough unique TCP ports remain for this campaign")
        sockets: list[socket.socket] = []
        selected: list[int] = []
        try:
            for _ in range(max(128, count * 8)):
                if len(selected) == count:
                    _allocated_ports.update(selected)
                    return selected
                listener = socket.socket()
                sockets.append(listener)
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]
                if port in _allocated_ports or port in selected:
                    listener.close()
                    sockets.pop()
                    continue
                selected.append(port)
            raise RuntimeError(
                "could not allocate unique TCP ports within bounded attempts"
            )
        finally:
            for listener in sockets:
                listener.close()


def exact_int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return None
    return None


def audit_record_digest(record: dict[str, Any]) -> str:
    sequence = exact_int(record.get("sequence"))
    previous = record.get("previous_sha256")
    event = record.get("event")
    assert sequence is not None and sequence > 0, record
    assert isinstance(previous, str) and len(previous) == 64, record
    assert isinstance(event, dict), record
    event_bytes = json.dumps(
        event,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")
    digest = hashlib.sha256()
    digest.update(b"epoch/audit-journal/v1\0")
    digest.update(sequence.to_bytes(8, "big"))
    digest.update(bytes.fromhex(previous))
    digest.update(len(event_bytes).to_bytes(8, "big"))
    digest.update(event_bytes)
    return digest.hexdigest()


def verify_audit_page(
    document: dict[str, Any],
    after_sequence: int,
    previous_digest: str,
) -> tuple[list[dict[str, Any]], int, str, bool]:
    records = document.get("records")
    next_sequence = exact_int(document.get("next_sequence"))
    end_of_journal = document.get("end_of_journal")
    assert isinstance(records, list), document
    assert next_sequence is not None and next_sequence >= after_sequence, document
    assert isinstance(end_of_journal, bool), document
    expected_sequence = after_sequence + 1
    for raw_record in records:
        assert isinstance(raw_record, dict), raw_record
        sequence = exact_int(raw_record.get("sequence"))
        assert sequence == expected_sequence, raw_record
        assert raw_record.get("format_version") == 1, raw_record
        assert raw_record.get("previous_sha256") == previous_digest, raw_record
        digest = audit_record_digest(raw_record)
        assert raw_record.get("record_sha256") == digest, raw_record
        previous_digest = digest
        expected_sequence += 1
    if records:
        assert next_sequence == expected_sequence - 1, document
    return records, next_sequence, previous_digest, end_of_journal


def wait_until(
    description: str,
    check: Callable[[], Any],
    *,
    timeout_seconds: float = TIMEOUT_SECONDS,
) -> Any:
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result is not None and result is not False:
                return result
        except (OSError, ValueError, AssertionError) as error:
            last_error = error
        time.sleep(0.1)
    detail = f": {last_error}" if last_error is not None else ""
    raise AssertionError(f"timed out waiting for {description}{detail}")


class RegionalCluster:
    def __init__(self) -> None:
        ports = allocate_ports(8)
        self.http_ports = dict(zip(NODES, ports[:3], strict=True))
        self.peer_ports = dict(zip(NODES, ports[3:6], strict=True))
        self.control_http_port = ports[6]
        self.control_grpc_port = ports[7]
        self.project = os.environ.get(
            "EPOCH_REGIONAL_PROJECT_NAME", f"epoch-regional-smoke-{os.getpid()}"
        )
        self.artifact_dir = os.environ.get("EPOCH_REGIONAL_ARTIFACT_DIR")
        self.temporary_directory = tempfile.TemporaryDirectory(
            prefix="epoch-regional-control-"
        )
        self.control_binary = Path(self.temporary_directory.name) / "epoch-control"
        self.control_legacy_state_path = (
            Path(self.temporary_directory.name) / "control-registry.db"
        )
        self.control_audit_path = Path(self.temporary_directory.name) / "audit.ndjson"
        self.control_log = (
            Path(self.temporary_directory.name) / "epoch-control.log"
        ).open("w+", encoding="utf-8")
        self.control_process: subprocess.Popen[str] | None = None
        self.environment = os.environ.copy()
        for node in NODES:
            self.environment[f"EPOCH_REGIONAL_HTTP_PORT_{node}"] = str(
                self.http_ports[node]
            )
            self.environment[f"EPOCH_REGIONAL_PEER_PORT_{node}"] = str(
                self.peer_ports[node]
            )

    def compose(
        self, *arguments: str, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                "docker",
                "compose",
                "--project-name",
                self.project,
                "--file",
                str(COMPOSE_FILE),
                *arguments,
            ],
            cwd=REPO_ROOT,
            env=self.environment,
            check=check,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )

    def start(self) -> None:
        arguments = ["up", "--detach"]
        if os.environ.get("EPOCH_REGIONAL_USE_EXISTING_IMAGE") == "1":
            arguments.insert(1, "--no-build")
        else:
            arguments.insert(1, "--build")
        try:
            result = self.compose(*arguments)
        except subprocess.CalledProcessError as error:
            if error.stdout:
                print(error.stdout, end="")
            raise
        if result.stdout:
            print(result.stdout, end="")

    def service(self, node: int) -> str:
        return f"epoch-regional-{node}"

    def stop_node(self, node: int) -> None:
        self.compose("kill", "--signal", "SIGKILL", self.service(node))

    def start_node(self, node: int) -> None:
        self.compose("start", self.service(node))

    def crash_all(self) -> None:
        self.compose("kill", "--signal", "SIGKILL")

    def restart_all(self) -> None:
        self.compose("start")

    def start_control(self) -> None:
        if self.control_process is not None:
            raise AssertionError("epoch-control is already running")
        if not self.control_binary.exists():
            subprocess.run(
                [
                    "go",
                    "build",
                    "-o",
                    str(self.control_binary),
                    "./control/cmd/epoch-control",
                ],
                cwd=REPO_ROOT,
                env=self.environment,
                check=True,
                text=True,
            )
        environment = self.environment.copy()
        environment.update(
            {
                "EPOCH_CONTROL_ADDR": f"127.0.0.1:{self.control_http_port}",
                "EPOCH_CONTROL_GRPC_ADDR": f"127.0.0.1:{self.control_grpc_port}",
                "EPOCH_CONTROL_REGIONAL_ENDPOINTS": ",".join(
                    f"http://127.0.0.1:{self.http_ports[node]}" for node in NODES
                ),
                "EPOCH_CONTROL_ALLOWED_ORIGINS": "https://console.example.test",
                "EPOCH_CONTROL_RECONCILE_INTERVAL": "100ms",
                "EPOCH_CONTROL_INSTANCE_ID": "regional-runtime-control-0",
                "EPOCH_CONTROL_LEGACY_STATE_PATH": str(self.control_legacy_state_path),
                "EPOCH_CONTROL_AUDIT_PATH": str(self.control_audit_path),
                "EPOCH_AUTH_POLICY_PATH": str(AUTH_POLICY_PATH),
                "EPOCH_CONTROL_REGIONAL_TOKEN": CONTROL_TOKEN,
            }
        )
        self.control_process = subprocess.Popen(
            [str(self.control_binary)],
            cwd=REPO_ROOT,
            env=environment,
            text=True,
            stdout=self.control_log,
            stderr=subprocess.STDOUT,
        )

        def healthy() -> bool:
            if (
                self.control_process is not None
                and self.control_process.poll() is not None
            ):
                raise AssertionError(
                    f"epoch-control exited with {self.control_process.returncode}"
                )
            return self.control_request("GET", "/healthz").status == 200

        wait_until("Go control plane to become healthy", healthy)
        health = self.control_request("GET", "/healthz")
        assert health.document.get("registry") == "catalog_consensus_v1", health
        assert health.document.get("registry_durable") is True, health

    def crash_control(self) -> None:
        if self.control_process is None or self.control_process.poll() is not None:
            raise AssertionError("epoch-control is not running")
        self.control_process.kill()
        self.control_process.wait(timeout=5)
        self.control_process = None

    def stop_control(self) -> None:
        if self.control_process is None:
            return
        if self.control_process.poll() is None:
            self.control_process.terminate()
            try:
                self.control_process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.control_process.kill()
                self.control_process.wait(timeout=5)
        self.control_process = None

    def capture_failure(self) -> None:
        self.control_log.flush()
        self.control_log.seek(0)
        control_output = self.control_log.read()
        if not self.artifact_dir:
            result = self.compose("logs", "--no-color", "--tail", "300", check=False)
            print(result.stdout, file=sys.stderr)
            print(control_output, file=sys.stderr)
            return
        destination = Path(self.artifact_dir)
        destination.mkdir(parents=True, exist_ok=True)
        for name, arguments in (
            ("containers.log", ("logs", "--no-color")),
            ("containers.txt", ("ps", "--all")),
        ):
            result = self.compose(*arguments, check=False)
            (destination / name).write_text(result.stdout, encoding="utf-8")
        (destination / "ports.json").write_text(
            json.dumps(
                {
                    "http": self.http_ports,
                    "peer": self.peer_ports,
                    "control_http": self.control_http_port,
                    "control_grpc": self.control_grpc_port,
                },
                indent=2,
                sort_keys=True,
            ),
            encoding="utf-8",
        )
        (destination / "epoch-control.log").write_text(control_output, encoding="utf-8")

    def close(self) -> None:
        self.stop_control()
        self.compose("down", "--volumes", "--remove-orphans", check=False)
        self.control_log.close()
        self.temporary_directory.cleanup()

    def request(
        self,
        node: int,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        *,
        timeout_seconds: float = 2,
    ) -> HttpResponse:
        request_headers = dict(headers or {})
        if path.startswith("/experimental/v1/regional/"):
            request_headers.setdefault("authorization", f"Bearer {ADMIN_TOKEN}")
        payload = None
        if body is not None:
            request_headers["content-type"] = "application/json"
            payload = json.dumps(body, separators=(",", ":")).encode()
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.http_ports[node]}{path}",
            data=payload,
            headers=request_headers,
            method=method,
        )
        try:
            response = urllib.request.urlopen(request, timeout=timeout_seconds)
        except urllib.error.HTTPError as error:
            raw = error.read()
            return HttpResponse(
                error.code,
                json.loads(raw) if raw else {},
                dict(error.headers.items()),
            )
        with response:
            raw = response.read()
            return HttpResponse(
                response.status,
                json.loads(raw) if raw else {},
                dict(response.headers.items()),
            )

    def control_request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> HttpResponse:
        request_headers = dict(headers or {})
        if path.startswith("/v1/"):
            request_headers.setdefault("authorization", f"Bearer {ADMIN_TOKEN}")
        payload = None
        if body is not None:
            request_headers["content-type"] = "application/json"
            payload = json.dumps(body, separators=(",", ":")).encode()
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.control_http_port}{path}",
            data=payload,
            headers=request_headers,
            method=method,
        )
        try:
            response = urllib.request.urlopen(request, timeout=2)
        except urllib.error.HTTPError as error:
            raw = error.read()
            return HttpResponse(
                error.code,
                json.loads(raw) if raw else {},
                dict(error.headers.items()),
            )
        with response:
            raw = response.read()
            return HttpResponse(
                response.status,
                json.loads(raw) if raw else {},
                dict(response.headers.items()),
            )

    def control_audit_records(self) -> list[dict[str, Any]]:
        return self._all_audit_records(
            lambda after: self.control_request(
                "GET", f"/v1/audit/events?after_sequence={after}&limit=1000"
            )
        )

    def node_audit_records(self, node: int) -> list[dict[str, Any]]:
        return self._all_audit_records(
            lambda after: self.request(
                node,
                "GET",
                f"/v1/admin/audit/events?after_sequence={after}&limit=1000",
                headers={"authorization": f"Bearer {ADMIN_TOKEN}"},
            )
        )

    @staticmethod
    def _all_audit_records(
        request_page: Callable[[int], HttpResponse],
    ) -> list[dict[str, Any]]:
        after_sequence = 0
        previous_digest = "0" * 64
        collected: list[dict[str, Any]] = []
        for _ in range(128):
            response = request_page(after_sequence)
            assert response.status == 200, response
            records, next_sequence, previous_digest, end_of_journal = verify_audit_page(
                response.document, after_sequence, previous_digest
            )
            assert records, response
            collected.extend(records)
            encoded = json.dumps(records, separators=(",", ":"))
            assert ADMIN_TOKEN not in encoded and CONTROL_TOKEN not in encoded, response
            after_sequence = next_sequence
            if end_of_journal:
                return collected
        raise AssertionError("audit export did not reach the journal tail in 128 pages")


def wait_for_nodes(cluster: RegionalCluster, nodes: tuple[int, ...] = NODES) -> None:
    def healthy() -> bool:
        return all(
            cluster.request(node, "GET", "/healthz").status == 200 for node in nodes
        )

    wait_until(f"nodes {nodes} to become healthy", healthy)


def wait_for_topology(cluster: RegionalCluster, expected_used_groups: int) -> None:
    expected_zones = {
        1: "ap-south-1a",
        2: "ap-south-1b",
        3: "ap-south-1c",
    }

    def observed() -> bool:
        for node in NODES:
            response = cluster.request(
                node, "GET", "/experimental/v1/regional/topology"
            )
            if response.status != 200:
                return False
            capacity = response.document.get("capacity")
            maintenance = response.document.get("maintenance")
            checkpoints = response.document.get("checkpoints")
            if (
                response.document.get("node_id") != str(node)
                or response.document.get("region") != "ap-south"
                or response.document.get("zone") != expected_zones[node]
                or response.document.get("node_class") != "general-purpose"
                or response.document.get("consensus_voter_node_ids") != ["1", "2", "3"]
                or not isinstance(capacity, dict)
                or capacity.get("max_consensus_groups") != 16
                or capacity.get("used_consensus_groups") != expected_used_groups
                or capacity.get("available_consensus_groups")
                != 16 - expected_used_groups
                or not isinstance(maintenance, dict)
                or maintenance.get("enabled") is not True
                or maintenance.get("interval_ms") != 100
                or exact_int(maintenance.get("passes")) is None
                or exact_int(maintenance.get("errors")) != 0
                or not isinstance(checkpoints, dict)
                or checkpoints.get("enabled") is not True
                or checkpoints.get("interval_ms") != 100
                or checkpoints.get("min_applied_entries") != 1
                or exact_int(checkpoints.get("passes")) is None
                or exact_int(checkpoints.get("errors")) != 0
            ):
                return False
        return True

    wait_until(
        f"regional topology to report {expected_used_groups} used groups",
        observed,
    )


def wait_for_automatic_checkpoints(
    cluster: RegionalCluster,
    expected_groups: int,
    require_local_creation: bool,
) -> None:
    def compacted() -> bool:
        for node in NODES:
            response = cluster.request(
                node, "GET", "/experimental/v1/regional/topology"
            )
            if response.status != 200:
                return False
            checkpoints = response.document.get("checkpoints")
            if not isinstance(checkpoints, dict):
                return False
            groups = checkpoints.get("groups")
            if (
                checkpoints.get("enabled") is not True
                or checkpoints.get("interval_ms") != 100
                or checkpoints.get("min_applied_entries") != 1
                or exact_int(checkpoints.get("errors")) != 0
                or exact_int(checkpoints.get("passes")) is None
                or not isinstance(groups, list)
                or len(groups) != expected_groups
            ):
                return False
            if require_local_creation:
                created = exact_int(checkpoints.get("checkpoints_created"))
                reclaimed = exact_int(checkpoints.get("compacted_log_entries"))
                if (
                    created is None
                    or created < expected_groups
                    or reclaimed is None
                    or reclaimed == 0
                ):
                    return False
            for group in groups:
                if not isinstance(group, dict):
                    return False
                applied = exact_int(group.get("applied_index"))
                checkpoint = exact_int(group.get("checkpoint_index"))
                retained = exact_int(group.get("retained_log_first_index"))
                if (
                    applied is None
                    or applied == 0
                    or checkpoint != applied
                    or retained != checkpoint + 1
                ):
                    return False
        return True

    wait_until(
        f"all {expected_groups} local consensus groups to checkpoint and compact",
        compacted,
    )


def current_maintenance_submissions(cluster: RegionalCluster) -> int:
    total = 0
    responding_nodes = 0
    for node in NODES:
        try:
            response = cluster.request(
                node, "GET", "/experimental/v1/regional/topology"
            )
        except OSError:
            continue
        if response.status != 200:
            continue
        maintenance = response.document.get("maintenance")
        assert isinstance(maintenance, dict), response.document
        assert maintenance.get("enabled") is True, maintenance
        assert maintenance.get("interval_ms") == 100, maintenance
        assert exact_int(maintenance.get("errors")) == 0, maintenance
        submissions = exact_int(maintenance.get("proposals_submitted"))
        assert submissions is not None, maintenance
        total += submissions
        responding_nodes += 1
    assert responding_nodes >= 2, responding_nodes
    return total


def wait_for_maintenance_submission(
    cluster: RegionalCluster, previous_submissions: int
) -> int:
    return wait_until(
        "a leader-proposed regional maintenance command",
        lambda: (
            current
            if (current := current_maintenance_submissions(cluster))
            > previous_submissions
            else None
        ),
    )


def create_resource(cluster: RegionalCluster, resource: Resource) -> None:
    body = {
        "request_token": f"container-create-{resource.kind}-{resource.name}-v1",
        "expected_generation": "0",
        "shard_count": 1,
        "replica_count": 3,
    }
    if resource == ADVANCED_QUEUE:
        body["configuration"] = {
            "durability": "quorum_durable",
            "visibility_timeout_ms": 5_000,
            "max_messages": 100,
            "retry": {
                "strategy": "fixed",
                "initial_delay_ms": 10,
                "max_delay_ms": 10,
                "jitter_percent": 0,
                "max_attempts": 3,
                "max_age_ms": None,
            },
            "dedupe_window_ms": 60_000,
            "advanced": {
                "max_active_bytes": 1_048_576,
                "overflow": "dead_letter_oldest",
                "idle_expiry_ms": 600_000,
                "priority_aging_interval_ms": 10,
                "dispatch": {
                    "messages_per_second": 1_000,
                    "burst": 100,
                    "max_in_flight": 100,
                    "failure_threshold": 2,
                    "open_interval_ms": 50,
                },
                "dead_letter_target": FAILED_QUEUE.name,
            },
        }

    def created() -> bool:
        for node in NODES:
            response = cluster.request(node, "PUT", resource.catalog_path, body)
            if response.status == 201:
                return True
        return False

    wait_until(f"catalog creation of {resource.kind}/{resource.name}", created)


def managed_resource_request(
    resource: Resource, shard_count: int = 1
) -> dict[str, Any]:
    return {
        "request_token": f"managed-create-{resource.kind}-{resource.name}-v1",
        "expected_generation": 0,
        "resource": {
            "organization": "acme",
            "project": "shop",
            "environment": "dev",
            "namespace": "core",
            "kind": resource.kind,
            "name": resource.name,
            "governance": {
                "owner": "team:platform",
                "cost_center": "cc-1042",
                "classification": "confidential",
                "tags": {
                    "profile": resource.kind,
                    "service": resource.name,
                },
            },
            "spec": {
                "shard_count": shard_count,
                "replica_count": 3,
                "placement": {
                    "allowed_regions": ["ap-south"],
                    "minimum_zones": 3,
                    "minimum_racks": 3,
                    "required_node_class": "general-purpose",
                },
            },
        },
    }


def assert_managed_governance(
    cluster: RegionalCluster, resource: Resource, expected_shards: int
) -> None:
    query = urllib.parse.urlencode(
        [
            ("owner", "TEAM:PLATFORM"),
            ("cost_center", "CC-1042"),
            ("classification", "confidential"),
            ("tag", f"service={resource.name}"),
            ("tag", f"profile={resource.kind}"),
        ]
    )
    inventory = cluster.control_request("GET", f"/v1/regional/resources?{query}")
    assert inventory.status == 200, inventory
    resources = inventory.document.get("resources")
    assert isinstance(resources, list) and len(resources) == 1, inventory
    governed = resources[0]
    assert isinstance(governed, dict), governed
    assert governed.get("canonical_name") == (
        f"acme/shop/dev/core/{resource.kind}/{resource.name}"
    ), governed
    assert governed.get("governance") == {
        "owner": "team:platform",
        "cost_center": "cc-1042",
        "classification": "confidential",
        "tags": {"profile": resource.kind, "service": resource.name},
    }, governed
    attribution = inventory.document.get("cost_attribution")
    assert attribution == [
        {
            "cost_center": "cc-1042",
            "classification": "confidential",
            "resource_count": 1,
            "shard_count": expected_shards,
        }
    ], attribution

    for node in NODES:
        catalog = cluster.request(node, "GET", resource.catalog_path)
        assert catalog.status == 200, catalog
        assert catalog.document.get("governance") == governed.get("governance"), catalog


def submit_managed_create(
    cluster: RegionalCluster, request: dict[str, Any], *, require_replay: bool = False
) -> None:
    # /healthz can succeed before the Catalog elects a leader. An unavailable
    # response does not establish whether a mutation committed. Reuse the
    # exact request, including its token and create-only generation fence.
    response = cluster.control_request("PUT", "/v1/resources", request)
    for delay in (0.1, 0.2, 0.4, 0.8, 1.6, 3.2):
        if response.status != 503 or response.document.get("code") != "unavailable":
            break
        time.sleep(delay)
        response = cluster.control_request("PUT", "/v1/resources", request)
    assert matches_create(request, response, require_replay=require_replay), response


def create_managed_resource(cluster: RegionalCluster, resource: Resource) -> None:
    request = managed_resource_request(resource, MANAGED_STREAM_SHARDS)
    submit_managed_create(cluster, request)


def create_managed_cache(cluster: RegionalCluster, resource: Resource) -> None:
    request = managed_resource_request(resource)
    spec = request["resource"]["spec"]
    assert isinstance(spec, dict)
    spec["configuration"] = {
        "shard_count": 1,
        "max_entries": 12,
        "max_memory_bytes": 262_144,
        "max_cold_bytes": 262_144,
        "default_ttl_ms": None,
        "eviction": "all_keys_lru",
        "durability": "quorum_durable",
    }
    submit_managed_create(cluster, request)
    managed = wait_for_managed_placement(
        cluster, resource, "ready", 3, expected_shards=1
    )
    assert managed.get("cache_configuration") == {
        "max_entries_per_shard": 12,
        "max_memory_bytes_per_shard": 262_144,
        "max_cold_bytes_per_shard": 262_144,
        "default_ttl_ms": None,
        "eviction": "all_keys_lru",
        "durability": "quorum_durable",
        "cold_latency_disclosure": "observed_local_file_read_micros_not_an_slo",
    }, managed


def prove_capacity_rejection(cluster: RegionalCluster) -> None:
    request = managed_resource_request(CAPACITY_REJECTED_RESOURCE, 15)
    submit_managed_create(cluster, request)
    canonical_name = "acme/shop/dev/core/stream/" + CAPACITY_REJECTED_RESOURCE.name

    def rejected() -> bool:
        inventory = cluster.control_request("GET", "/v1/regional/resources")
        resources = inventory.document.get("resources")
        if inventory.status != 200 or not isinstance(resources, list):
            return False
        matching = [
            item
            for item in resources
            if isinstance(item, dict) and item.get("canonical_name") == canonical_name
        ]
        return (
            len(matching) == 1
            and matching[0].get("phase") == "failed"
            and matching[0].get("observed_generation") == "0"
            and "consensus_group_capacity" in str(matching[0].get("message", ""))
            and matching[0].get("tablets") == []
        )

    wait_until("capacity admission to reject before catalog apply", rejected)
    for node in NODES:
        catalog = cluster.request(node, "GET", CAPACITY_REJECTED_RESOURCE.catalog_path)
        assert catalog.status == 404, catalog


def replay_managed_resource(cluster: RegionalCluster, resource: Resource) -> None:
    request = managed_resource_request(resource, MANAGED_STREAM_SHARDS)
    submit_managed_create(cluster, request, require_replay=True)


def wait_for_managed_placement(
    cluster: RegionalCluster,
    resource: Resource,
    phase: str,
    expected_reachable_voters: int,
    expected_shards: int = MANAGED_STREAM_SHARDS,
) -> dict[str, Any]:
    canonical_name = f"acme/shop/dev/core/{resource.kind}/{resource.name}"
    last_inventory: dict[str, Any] | None = None

    def observed() -> dict[str, Any] | None:
        nonlocal last_inventory
        response = cluster.control_request(
            "GET",
            "/v1/regional/resources",
            headers={"origin": "https://console.example.test"},
        )
        last_inventory = {
            "status": response.status,
            "cors_origin": response.headers.get("Access-Control-Allow-Origin"),
            "document": response.document,
        }
        if (
            response.status != 200
            or response.headers.get("Access-Control-Allow-Origin")
            != "https://console.example.test"
        ):
            return None
        resources = response.document.get("resources")
        if not isinstance(resources, list):
            return None
        matched = [
            item
            for item in resources
            if isinstance(item, dict) and item.get("canonical_name") == canonical_name
        ]
        if len(matched) != 1:
            return None
        managed = matched[0]
        if (
            managed.get("phase") != phase
            or managed.get("generation") != "1"
            or managed.get("observed_generation") != "1"
            or managed.get("catalog_generation") != "1"
            or managed.get("shard_count") != expected_shards
        ):
            return None
        tablets = managed.get("tablets")
        if not isinstance(tablets, list):
            return None
        if expected_reachable_voters == 0:
            return managed if len(tablets) == 0 else None
        if len(tablets) != expected_shards or any(
            not isinstance(tablet, dict) for tablet in tablets
        ):
            return None
        for shard_index, tablet in enumerate(tablets):
            if tablet.get("shard_index") != shard_index:
                return None
            for field in (
                "tablet_id",
                "consensus_group_id",
                "tablet_epoch",
                "resource_generation",
            ):
                value = tablet.get(field)
                if not isinstance(value, str) or not value.isdecimal():
                    return None
            if tablet.get("resource_generation") != managed.get("catalog_generation"):
                return None
            voters = tablet.get("voter_node_ids")
            if (
                not isinstance(voters, list)
                or len(voters) != 3
                or any(
                    not isinstance(voter, str) or not voter.isdecimal()
                    for voter in voters
                )
            ):
                return None
            reachable = tablet.get("reachable_voter_node_ids")
            if (
                not isinstance(reachable, list)
                or len(reachable) != expected_reachable_voters
                or len(set(reachable)) != len(reachable)
                or any(voter not in voters for voter in reachable)
            ):
                return None
            leader = tablet.get("leader_node_id")
            if not isinstance(leader, str) or leader not in reachable:
                return None
        placement = managed.get("placement")
        if not isinstance(placement, dict):
            return None
        nodes = placement.get("nodes")
        if (
            placement.get("minimum_zones") != 3
            or placement.get("achieved_zones") != 3
            or placement.get("minimum_racks") != 3
            or placement.get("achieved_racks") != 3
            or not isinstance(nodes, list)
            or len(nodes) != 3
            or {node.get("zone") for node in nodes if isinstance(node, dict)}
            != {"ap-south-1a", "ap-south-1b", "ap-south-1c"}
            or {node.get("rack") for node in nodes if isinstance(node, dict)}
            != {"rack-a", "rack-b", "rack-c"}
        ):
            return None
        return managed

    try:
        return wait_until(
            f"Go BFF to report {phase} placement for {resource.kind}/{resource.name}",
            observed,
        )
    except AssertionError as error:
        inventory = json.dumps(last_inventory, sort_keys=True, separators=(",", ":"))
        raise AssertionError(f"{error}; last_inventory={inventory}") from error


def wait_for_control_catalog_unavailable(cluster: RegionalCluster) -> HttpResponse:
    def unavailable() -> HttpResponse | None:
        response = cluster.control_request(
            "GET",
            "/v1/regional/resources",
            headers={"origin": "https://console.example.test"},
        )
        if (
            response.status == 503
            and response.document.get("code") == "unavailable"
            and response.headers.get("Access-Control-Allow-Origin")
            == "https://console.example.test"
        ):
            return response
        return None

    return wait_until(
        "Go BFF to fail closed while Catalog quorum is unavailable",
        unavailable,
    )


def wait_for_routes(
    cluster: RegionalCluster,
    resource: Resource,
    nodes: tuple[int, ...] = NODES,
    shard: int = 0,
) -> tuple[int, int]:
    previous: tuple[int, int] | None = None
    consecutive_observations = 0

    def converged() -> tuple[int, int] | None:
        nonlocal consecutive_observations, previous
        routes: list[tuple[int, dict[str, Any]]] = []
        try:
            for node in nodes:
                response = cluster.request(node, "GET", resource.route_path_for(shard))
                if response.status != 200:
                    previous = None
                    consecutive_observations = 0
                    return None
                routes.append((node, response.document))
        except OSError:
            previous = None
            consecutive_observations = 0
            raise
        leaders = [
            (node, exact_int(route.get("term")))
            for node, route in routes
            if route.get("accepts_writes") is True
        ]
        if len(leaders) != 1 or leaders[0][1] is None:
            previous = None
            consecutive_observations = 0
            return None
        observation = (leaders[0][0], leaders[0][1])
        if observation == previous:
            consecutive_observations += 1
        else:
            previous = observation
            consecutive_observations = 1
        return observation if consecutive_observations >= 3 else None

    return wait_until(
        f"{resource.kind}/{resource.name} shard {shard} routes on nodes {nodes}",
        converged,
    )


def profile_write(resource: Resource, term: int, sequence: int) -> tuple[str, dict]:
    expected_term = str(term)
    if resource.kind == "stream":
        return "records", {
            "idempotency_key": f"container-stream-{sequence}",
            "expected_term": expected_term,
            "partition": 0,
            "envelope": {
                "id": f"order-{sequence}",
                "source": "regional-container-test",
                "type": "order.created",
                "time_ms": str(sequence),
                "payload": {"id": sequence},
            },
        }
    if resource.kind == "cache":
        return "mutations", {
            "idempotency_key": f"container-cache-{sequence}",
            "expected_term": expected_term,
            "operation": {
                "kind": "set",
                "key": f"session-{sequence}",
                "value": {"kind": "string", "value": "ready"},
            },
        }
    envelope_type = "job.created" if resource.kind == "queue" else "order.created"
    operation_kind = "enqueue" if resource.kind == "queue" else "publish"
    return "mutations", {
        "idempotency_key": f"container-{resource.kind}-{sequence}",
        "expected_term": expected_term,
        "operation": {
            "kind": operation_kind,
            "envelope": {
                "id": f"{resource.name}-{sequence}",
                "source": "regional-container-test",
                "type": envelope_type,
                "time_ms": str(sequence),
                "payload": {"id": sequence},
            },
        },
    }


def write_profile(
    cluster: RegionalCluster,
    resource: Resource,
    sequence: int,
    nodes: tuple[int, ...] = NODES,
) -> tuple[int, int]:
    leader, term = wait_for_routes(cluster, resource, nodes)
    operation, body = profile_write(resource, term, sequence)
    response = cluster.request(
        leader,
        "POST",
        f"{resource.route_path}/data/{operation}",
        body,
        FENCE_HEADERS,
    )
    assert 200 <= response.status < 300, (
        resource,
        response.status,
        response.document,
    )
    assert response.document.get("state") == "committed", response.document
    return leader, term


def wait_for_profile_apply(
    cluster: RegionalCluster,
    resource: Resource,
    expected: int,
    nodes: tuple[int, ...] = NODES,
    shard: int = 0,
    timeout_seconds: float = TIMEOUT_SECONDS,
) -> str:
    def converged() -> str | None:
        observations: dict[int, dict[str, object]] = {}
        for node in nodes:
            response = cluster.request(
                node,
                "GET",
                f"{resource.route_path_for(shard)}/data/status",
                headers=LOCAL_STALE_FENCE_HEADERS,
            )
            applied = exact_int(response.document.get("applied_command_count"))
            digest = response.document.get("state_digest")
            observations[node] = {
                "status": response.status,
                "applied_command_count": applied,
                "state_digest": digest,
            }
        digests = [observation["state_digest"] for observation in observations.values()]
        if (
            any(observation["status"] != 200 for observation in observations.values())
            or any(
                observation["applied_command_count"] != expected
                for observation in observations.values()
            )
            or any(not isinstance(digest, str) for digest in digests)
            or len(set(digests)) != 1
        ):
            raise AssertionError(
                "last observations: "
                + json.dumps(observations, sort_keys=True, separators=(",", ":"))
            )
        return str(digests[0])

    return wait_until(
        f"{resource.kind}/{resource.name} shard {shard} to apply {expected} commands on {nodes}",
        converged,
        timeout_seconds=timeout_seconds,
    )


def wait_for_profile_recovery(
    cluster: RegionalCluster,
    resource: Resource,
    expected: int,
    nodes: tuple[int, ...] = NODES,
    shard: int = 0,
) -> str:
    """Wait for a restarted voter to rejoin an exact replicated state."""

    return wait_for_profile_apply(
        cluster,
        resource,
        expected,
        nodes,
        shard,
        timeout_seconds=RECOVERY_TIMEOUT_SECONDS,
    )


def wait_for_profile_convergence(
    cluster: RegionalCluster,
    resource: Resource,
    minimum_applied: int,
    nodes: tuple[int, ...] = NODES,
    shard: int = 0,
) -> int:
    """Wait for equal state after leader maintenance may add a bounded command."""

    def converged() -> int | None:
        observations: list[tuple[int, str]] = []
        for node in nodes:
            response = cluster.request(
                node,
                "GET",
                f"{resource.route_path_for(shard)}/data/status",
                headers=LOCAL_STALE_FENCE_HEADERS,
            )
            applied = exact_int(response.document.get("applied_command_count"))
            digest = response.document.get("state_digest")
            if (
                response.status != 200
                or applied is None
                or applied < minimum_applied
                or not isinstance(digest, str)
            ):
                return None
            observations.append((applied, digest))
        return observations[0][0] if len(set(observations)) == 1 else None

    return wait_until(
        f"{resource.kind}/{resource.name} shard {shard} to converge after at least "
        f"{minimum_applied} commands on {nodes}",
        converged,
    )


def wait_for_catalog(
    cluster: RegionalCluster, expected_resources: int, expected_tablets: int
) -> str:
    def converged() -> str | None:
        digests: list[str] = []
        for node in NODES:
            response = cluster.request(node, "GET", "/experimental/v1/regional/catalog")
            if response.status != 200:
                return None
            if (
                exact_int(response.document.get("resource_count")) != expected_resources
                or exact_int(response.document.get("tablet_count")) != expected_tablets
            ):
                return None
            digest = response.document.get("state_digest")
            if not isinstance(digest, str):
                return None
            digests.append(digest)
        return digests[0] if len(set(digests)) == 1 else None

    return wait_until(
        f"catalog convergence for {expected_resources} resources and {expected_tablets} tablets",
        converged,
    )


def python_stream_client(cluster: RegionalCluster) -> Any:
    sdk_source = str(REPO_ROOT / "sdk/python/src")
    if sdk_source not in sys.path:
        sys.path.insert(0, sdk_source)
    epoch_sdk = importlib.import_module("epoch_sdk")
    return epoch_sdk.RegionalStreamClient(
        [f"http://127.0.0.1:{cluster.http_ports[node]}" for node in NODES],
        token=ADMIN_TOKEN,
        scope=epoch_sdk.RegionalScope("acme", "shop", "dev", "core"),
        timeout=2.0,
    )


def assert_python_sdk_consumer_session(
    cluster: RegionalCluster,
    resource: Resource,
) -> dict[str, Any]:
    observed = python_stream_client(cluster).consumer_session(resource.name, "billing")
    assert observed.get("shard_index") == 0, observed
    session = observed.get("session")
    assert isinstance(session, dict), observed
    assert session.get("exists") is True, observed
    assert session.get("group") == "billing", observed
    assert session.get("shard_count") == 3, observed
    assert session.get("group_generation") == "3", observed
    members = session.get("members")
    assert isinstance(members, list) and len(members) == 1, observed
    assert members[0].get("member_id") == "python-worker-b", observed
    assert members[0].get("assigned_shards") == [0, 1, 2], observed
    return observed


def assert_python_sdk_stream_batch(
    cluster: RegionalCluster,
    resource: Resource,
) -> None:
    fetched = python_stream_client(cluster).fetch(resource.name, 1, 0, limit=10)
    records = fetched.get("records")
    assert fetched.get("shard_index") == 1, fetched
    assert isinstance(records, list), fetched
    assert [record.get("envelope", {}).get("id") for record in records] == [
        "managed-orders-shard-1",
        "managed-orders-batch-1",
        "managed-orders-batch-2",
    ], fetched
    assert all(record.get("partition") == 1 for record in records), fetched


def assert_python_sdk_fenced_consumption(
    cluster: RegionalCluster,
    resource: Resource,
) -> None:
    client = python_stream_client(cluster)
    for shard in range(MANAGED_STREAM_SHARDS):
        lag = client.lag(resource.name, shard, "billing")
        checkpoint = lag.get("checkpoint")
        assert isinstance(checkpoint, dict), lag
        assert checkpoint.get("member_id") == "python-worker-b", lag
        assert checkpoint.get("group_generation") == "3", lag
        assert checkpoint.get("session_fenced") is True, lag
        fetched = client.fetch_claimed_group(
            resource.name,
            shard,
            "billing",
            "python-worker-b",
            3,
            limit=10,
        )
        records = fetched.get("records")
        assert isinstance(records, list), fetched
        expected = (
            ["managed-orders-batch-1", "managed-orders-batch-2"] if shard == 1 else []
        )
        assert [
            record.get("envelope", {}).get("id") for record in records
        ] == expected, fetched


def prove_python_sdk_native_stream_after_failover(
    cluster: RegionalCluster,
    resource: Resource,
) -> None:
    sdk_source = str(REPO_ROOT / "sdk/python/src")
    if sdk_source not in sys.path:
        sys.path.insert(0, sdk_source)
    epoch_sdk = importlib.import_module("epoch_sdk")
    client = python_stream_client(cluster)
    event = epoch_sdk.EventEnvelope(
        id="managed-orders-2",
        key="customer-2",
        source="python-regional-sdk",
        event_type="order.created",
        payload={"id": 2},
        time_ms=2,
    )
    committed = client.append_keyed(resource.name, "python-sdk-append-2", event)
    assert committed.get("state") == "committed", committed
    assert committed.get("shard_index") == 0, committed

    replayed = client.append_keyed(resource.name, "python-sdk-append-2", event)
    assert replayed.get("state") == "committed", replayed
    receipt = replayed.get("receipt")
    assert isinstance(receipt, dict) and receipt.get("disposition") == "replayed", (
        replayed
    )
    assert receipt.get("partition") == 0, replayed

    fetched = client.fetch(resource.name, 0, 0, limit=10)
    records = fetched.get("records")
    assert isinstance(records, list) and [
        record.get("envelope", {}).get("id") for record in records
    ] == ["order-1", "managed-orders-2"], fetched

    checkpoint = client.commit_offset(
        resource.name,
        0,
        "billing",
        "python-worker",
        1,
        2,
        idempotency_key="python-sdk-checkpoint-2",
    )
    assert checkpoint.get("state") == "committed", checkpoint
    lag = client.lag(resource.name, 0, "billing")
    observation = lag.get("checkpoint")
    assert isinstance(observation, dict), lag
    assert observation.get("committed_offset") == "2", lag
    assert observation.get("lag") == "0", lag

    retention_submissions = current_maintenance_submissions(cluster)
    configured = client.configure_retention(
        resource.name,
        0,
        "python-sdk-retention-1",
        epoch_sdk.StreamRetentionPolicy(
            max_records_per_partition=1,
            max_bytes_per_partition=1_048_576,
            # Keep the count-pruning assertion independent from a slow CI host,
            # then prove the automatic age deadline without racing the request
            # sequence that immediately precedes this policy change.
            max_age_ms=10_000,
        ),
    )
    assert configured.get("state") == "committed", configured
    retention_receipt = configured.get("receipt")
    assert isinstance(retention_receipt, dict), configured
    assert retention_receipt.get("base_offset") == "1", configured
    assert retention_receipt.get("retained_records") == 1, configured

    def retention_expired() -> dict[str, Any] | None:
        retention = client.retention(resource.name, 0)
        observation = retention.get("retention")
        if not isinstance(observation, dict):
            return None
        if (
            observation.get("base_offset") != "2"
            or observation.get("end_offset") != "2"
            or observation.get("retained_records") != 0
        ):
            return None
        return retention

    wait_until("automatic Stream age retention", retention_expired)
    wait_for_maintenance_submission(cluster, retention_submissions)

    for shard, key in ((1, "customer-0"), (2, "customer-1")):
        keyed_event = epoch_sdk.EventEnvelope(
            id=f"managed-orders-shard-{shard}",
            key=key,
            source="python-regional-sdk",
            event_type="order.created",
            payload={"shard": shard},
            time_ms=10 + shard,
        )
        assert epoch_sdk.stream_shard_for(key, MANAGED_STREAM_SHARDS) == shard
        keyed = client.append_keyed(
            resource.name, f"python-sdk-keyed-shard-{shard}", keyed_event
        )
        keyed_receipt = keyed.get("receipt")
        assert keyed.get("shard_index") == shard, keyed
        assert isinstance(keyed_receipt, dict), keyed
        assert keyed_receipt.get("partition") == shard, keyed
        fetched = client.fetch(resource.name, shard, 0, limit=10)
        records = fetched.get("records")
        assert fetched.get("shard_index") == shard, fetched
        assert isinstance(records, list) and [
            record.get("envelope", {}).get("id") for record in records
        ] == [keyed_event.id], fetched
        assert all(record.get("partition") == shard for record in records), fetched
        checkpoint = client.commit_offset(
            resource.name,
            shard,
            "billing",
            f"python-worker-{shard}",
            1,
            1,
            idempotency_key=f"python-sdk-checkpoint-shard-{shard}",
        )
        checkpoint_receipt = checkpoint.get("receipt")
        assert isinstance(checkpoint_receipt, dict), checkpoint
        assert checkpoint_receipt.get("partition") == shard, checkpoint
        lag = client.lag(resource.name, shard, "billing")
        observation = lag.get("checkpoint")
        assert lag.get("shard_index") == shard, lag
        assert isinstance(observation, dict), lag
        assert observation.get("partition") == shard, lag
        assert observation.get("lag") == "0", lag

        if shard == 1:
            batch = epoch_sdk.StreamBatchFrame.encode(
                [
                    epoch_sdk.StreamBatchRecord(
                        101,
                        epoch_sdk.EventEnvelope(
                            id="managed-orders-batch-1",
                            key="customer-0",
                            source="python-regional-sdk",
                            event_type="order.created",
                            payload={"batch": 1},
                            time_ms=21,
                        ),
                    ),
                    epoch_sdk.StreamBatchRecord(
                        102,
                        epoch_sdk.EventEnvelope(
                            id="managed-orders-batch-2",
                            key="customer-0",
                            source="python-regional-sdk",
                            event_type="order.created",
                            payload={"batch": 2},
                            time_ms=22,
                        ),
                    ),
                ],
                "gzip",
            )
            # Trigger the append from the first heartbeat. A buffered response
            # or a one-time snapshot cannot deliver the batch in this session.
            followed: list[dict[str, Any]] = []
            committed_batch: dict[str, Any] = {}

            def receive(frame: dict[str, Any]) -> None:
                followed.append(frame)
                if len(followed) == 1:
                    assert frame["record"] is None and frame["next_offset"] == "1", (
                        frame
                    )
                    committed_batch.update(
                        client.append_batch(
                            resource.name, shard, "python-sdk-gzip-batch-1", batch
                        )
                    )

            client.follow(resource.name, shard, 1, frames=6, receive=receive)
            assert len(followed) == 6, followed
            assert [
                frame["record"]["envelope"]["id"]
                for frame in followed
                if frame["record"] is not None
            ] == ["managed-orders-batch-1", "managed-orders-batch-2"], followed
            resumed: list[dict[str, Any]] = []
            client.follow(
                resource.name,
                shard,
                int(followed[-1]["next_offset"]),
                frames=1,
                resource_generation=followed[-1]["resource_generation"],
                receive=resumed.append,
            )
            assert resumed[0]["record"] is None and resumed[0]["next_offset"] == "3", (
                resumed
            )
            assert committed_batch.get("state") == "committed", committed_batch
            batch_receipt = committed_batch.get("receipt", {}).get("batch")
            assert isinstance(batch_receipt, dict), committed_batch
            assert batch_receipt.get("compression") == "gzip", committed_batch
            assert batch_receipt.get("record_count") == 2, committed_batch
            correlated = batch_receipt.get("records")
            assert isinstance(correlated, list), committed_batch
            assert [record.get("client_sequence") for record in correlated] == [
                101,
                102,
            ], committed_batch
            assert all(record.get("partition") == shard for record in correlated), (
                committed_batch
            )
            replayed_batch = client.append_batch(
                resource.name,
                shard,
                "python-sdk-gzip-batch-1",
                batch,
            )
            assert replayed_batch.get("receipt", {}).get("disposition") == "replayed", (
                replayed_batch
            )
            assert replayed_batch.get("receipt", {}).get("batch") == batch_receipt, (
                replayed_batch
            )
            assert_python_sdk_stream_batch(cluster, resource)

    joined_a = client.join_consumer_session(
        resource.name,
        "billing",
        "python-worker-a",
        2_000,
        idempotency_key="python-sdk-session-join-a",
    )
    receipt_a = joined_a.get("receipt")
    assert isinstance(receipt_a, dict), joined_a
    assert receipt_a.get("outcome") == "applied", joined_a
    assert receipt_a.get("group_generation") == "1", joined_a
    assert receipt_a.get("assigned_shards") == [0, 1, 2], joined_a

    joined_b = client.join_consumer_session(
        resource.name,
        "billing",
        "python-worker-b",
        300_000,
        idempotency_key="python-sdk-session-join-b",
    )
    receipt_b = joined_b.get("receipt")
    assert isinstance(receipt_b, dict), joined_b
    assert receipt_b.get("outcome") == "applied", joined_b
    assert receipt_b.get("group_generation") == "2", joined_b
    assert receipt_b.get("assigned_shards") == [1], joined_b
    assert [
        member.get("assigned_shards") for member in receipt_b.get("members", [])
    ] == [
        [0, 2],
        [1],
    ], joined_b

    heartbeat = client.heartbeat_consumer_session(
        resource.name,
        "billing",
        "python-worker-b",
        2,
        idempotency_key="python-sdk-session-heartbeat-b",
    )
    heartbeat_receipt = heartbeat.get("receipt")
    assert isinstance(heartbeat_receipt, dict), heartbeat
    assert heartbeat_receipt.get("outcome") == "applied", heartbeat
    assert heartbeat_receipt.get("group_generation") == "2", heartbeat

    session_submissions = current_maintenance_submissions(cluster)
    wait_until(
        "automatic Stream consumer-session expiry",
        lambda: assert_python_sdk_consumer_session(cluster, resource),
    )
    wait_for_maintenance_submission(cluster, session_submissions)

    claimed = client.claim_consumer_session(
        resource.name,
        "billing",
        "python-worker-b",
        3,
        idempotency_key_prefix="python-sdk-session-claim-b-3",
    )
    assert claimed == (0, 1, 2), claimed
    assert_python_sdk_fenced_consumption(cluster, resource)
    try:
        client.fetch_claimed_group(
            resource.name,
            1,
            "billing",
            "python-worker-a",
            2,
            limit=1,
        )
    except epoch_sdk.EpochAPIError as error:
        assert error.status == 409 and error.code == "fenced", error
    else:
        raise AssertionError(
            "stale consumer member unexpectedly fetched claimed records"
        )


def stream_state_result(document: dict[str, Any], expected_kind: str) -> dict[str, Any]:
    assert document.get("state") == "committed", document
    receipt = document.get("receipt")
    assert isinstance(receipt, dict), document
    result = receipt.get("result")
    assert isinstance(result, dict) and result.get("kind") == expected_kind, document
    value = result.get("value")
    assert isinstance(value, dict), document
    return value


def prove_python_sdk_advanced_stream(
    cluster: RegionalCluster, resource: Resource
) -> str:
    epoch_sdk = importlib.import_module("epoch_sdk")
    client = python_stream_client(cluster)
    producer_event = epoch_sdk.EventEnvelope(
        id="advanced-producer-1",
        key="order-advanced",
        source="python-regional-sdk",
        event_type="order.updated",
        payload={"version": 1},
        time_ms=100,
    )
    rejected = client.append_idempotent(
        resource.name,
        0,
        "advanced-sequence-gap",
        "advanced-producer",
        1,
        1,
        producer_event,
    )
    assert stream_state_result(rejected, "rejected").get("code") == "conflict"
    replayed_rejection = client.append_idempotent(
        resource.name,
        0,
        "advanced-sequence-gap",
        "advanced-producer",
        1,
        1,
        producer_event,
    )
    assert replayed_rejection.get("receipt", {}).get("disposition") == "replayed", (
        replayed_rejection
    )
    assert stream_state_result(replayed_rejection, "rejected") == stream_state_result(
        rejected, "rejected"
    )

    appended = client.append_idempotent(
        resource.name,
        0,
        "advanced-producer-zero",
        "advanced-producer",
        1,
        0,
        producer_event,
    )
    assert stream_state_result(appended, "producer_append").get("disposition") == "new"
    producer_duplicate = client.append_idempotent(
        resource.name,
        0,
        "advanced-producer-duplicate",
        "advanced-producer",
        1,
        0,
        producer_event,
    )
    assert (
        stream_state_result(producer_duplicate, "producer_append").get("disposition")
        == "duplicate"
    )

    stream_state_result(
        client.begin_transaction(
            resource.name,
            0,
            "advanced-tx-begin",
            "advanced-tx",
            "advanced-producer",
            1,
        ),
        "transaction",
    )
    transaction_event = epoch_sdk.EventEnvelope(
        id="advanced-transaction-1",
        key="order-advanced",
        source="python-regional-sdk",
        event_type="order.updated",
        payload={"version": 2},
        time_ms=101,
    )
    stream_state_result(
        client.append_transaction(
            resource.name,
            0,
            "advanced-tx-append",
            "advanced-tx",
            "advanced-producer",
            1,
            1,
            [transaction_event],
        ),
        "producer_append",
    )
    committed_before = client.fetch(resource.name, 0, 0, limit=10)
    uncommitted_before = client.fetch(
        resource.name, 0, 0, limit=10, isolation="read_uncommitted"
    )
    assert len(committed_before.get("records", [])) == 2, committed_before
    assert len(uncommitted_before.get("records", [])) == 3, uncommitted_before
    dedicated = client.consume_long_poll(
        resource.name,
        0,
        1,
        limit=1,
        mode="dedicated",
        consumer_id="advanced-consumer",
        wait_ms=1_000,
    )
    assert dedicated.get("mode") == "dedicated", dedicated
    assert dedicated.get("consumer_id") == "advanced-consumer", dedicated

    committed_transaction = client.commit_transaction(
        resource.name,
        0,
        "advanced-tx-commit",
        "advanced-tx",
        offset_commit=epoch_sdk.StreamOffsetCommit("advanced-workers", 0, 3),
    )
    assert (
        stream_state_result(committed_transaction, "transaction").get("status")
        == "committed"
    )
    checkpoint = client.lag(resource.name, 0, "advanced-workers").get("checkpoint")
    assert isinstance(checkpoint, dict) and checkpoint.get("committed_offset") == "3"

    return finish_python_sdk_advanced_stream(cluster, resource, client, epoch_sdk)


def finish_python_sdk_advanced_stream(
    cluster: RegionalCluster,
    resource: Resource,
    client: Any,
    epoch_sdk: Any,
) -> str:
    stream_state_result(
        client.begin_transaction(
            resource.name,
            0,
            "advanced-abort-begin",
            "advanced-abort",
            "advanced-producer",
            1,
        ),
        "transaction",
    )
    aborted_event = epoch_sdk.EventEnvelope(
        id="advanced-aborted-1",
        key="order-aborted",
        source="python-regional-sdk",
        event_type="order.cancelled",
        payload=None,
        time_ms=102,
    )
    stream_state_result(
        client.append_transaction(
            resource.name,
            0,
            "advanced-abort-append",
            "advanced-abort",
            "advanced-producer",
            1,
            2,
            [aborted_event],
        ),
        "producer_append",
    )
    aborted = client.abort_transaction(
        resource.name, 0, "advanced-abort-commit", "advanced-abort"
    )
    assert stream_state_result(aborted, "transaction").get("status") == "aborted"

    capture = client.capture(
        resource.name,
        0,
        "advanced-capture-command",
        "advanced-manual",
        0,
        3,
        format="json_array",
    )
    assert stream_state_result(capture, "capture").get("record_count") == 3
    replicated_event = epoch_sdk.EventEnvelope(
        id="advanced-replica-1",
        key="remote-order",
        source="remote-cluster",
        event_type="order.imported",
        payload={"remote": True},
        time_ms=103,
    )
    replication_batch = epoch_sdk.StreamReplicationBatch(
        source_cluster="remote-east",
        source_stream="remote-orders",
        source_partition=2,
        first_source_offset=0,
        records=(
            epoch_sdk.StreamReplicationRecord(
                source_offset=0,
                envelope=replicated_event,
                traversed_clusters=("remote-east",),
            ),
        ),
    )
    replicated = client.replicate(
        resource.name, 0, "advanced-replication", replication_batch
    )
    assert stream_state_result(replicated, "replication").get("duplicate") is False
    replicated_retry = client.replicate(
        resource.name, 0, "advanced-replication-retry", replication_batch
    )
    assert stream_state_result(replicated_retry, "replication").get("duplicate") is True

    advice = client.partition_advice(resource.name, 1, 1)
    partition_advice = advice.get("advice")
    assert isinstance(partition_advice, dict), advice
    assert partition_advice.get("current_partitions") == 1, advice
    assert exact_int(partition_advice.get("recommended_partitions")) is not None, advice
    return finish_python_sdk_advanced_storage(cluster, resource, client, epoch_sdk)


def finish_python_sdk_advanced_storage(
    cluster: RegionalCluster,
    resource: Resource,
    client: Any,
    epoch_sdk: Any,
) -> str:
    configured = client.configure_capture_schedule(
        resource.name,
        0,
        "advanced-capture-schedule",
        "advanced-automatic",
        1_000,
    )
    configured_schedule = stream_state_result(configured, "capture_schedule")
    first_deadline = exact_int(configured_schedule.get("next_capture_at_ms"))
    assert first_deadline is not None, configured

    def automatic_capture_completed() -> dict[str, Any] | None:
        observation = client.capture_schedule(resource.name, 0, "advanced-automatic")
        schedule = observation.get("schedule")
        if not isinstance(schedule, dict) or schedule.get("next_offset") != "5":
            return None
        return schedule

    automatic_schedule = wait_until(
        "automatic Stream capture to commit", automatic_capture_completed
    )
    automatic_capture_id = f"auto-advanced-automatic-{first_deadline:020d}"
    automatic_artifact = client.capture_artifact(resource.name, 0, automatic_capture_id)
    artifact = automatic_artifact.get("artifact")
    assert isinstance(artifact, dict) and artifact.get("record_count") == 4, (
        automatic_artifact
    )
    slowed = client.configure_capture_schedule(
        resource.name,
        0,
        "advanced-capture-schedule-slow",
        "advanced-automatic",
        2_678_400_000,
    )
    slowed_schedule = stream_state_result(slowed, "capture_schedule")
    previous_deadline = exact_int(automatic_schedule.get("next_capture_at_ms"))
    slowed_deadline = exact_int(slowed_schedule.get("next_capture_at_ms"))
    assert slowed_schedule.get("next_offset") == "5", slowed
    assert previous_deadline is not None and slowed_deadline is not None, slowed
    assert slowed_deadline > previous_deadline, slowed

    compacted = client.compact(
        resource.name, 0, "advanced-compaction", tombstone_retention_ms=1
    )
    compaction = stream_state_result(compacted, "compaction")
    assert compaction.get("removed_records") == 2, compacted
    tiered = client.tier_prefix(
        resource.name, 0, "advanced-tier", before_offset=4, max_records=10
    )
    tier = stream_state_result(tiered, "tier")
    assert tier.get("record_count") == 2, tiered
    rejected_after_tier = client.compact(
        resource.name, 0, "advanced-compact-after-tier", tombstone_retention_ms=1
    )
    assert (
        stream_state_result(rejected_after_tier, "rejected").get("code") == "conflict"
    )

    merged = client.fetch_superstream(
        (
            epoch_sdk.StreamSuperstreamMember("advanced", resource.name, 0),
            epoch_sdk.StreamSuperstreamMember("baseline", "orders", 0),
        ),
        limit=10,
    )
    assert merged.get("member_count") == 2, merged
    assert {record.get("member") for record in merged.get("records", [])} == {
        "advanced",
        "baseline",
    }, merged
    wait_for_profile_convergence(cluster, resource, 16)
    assert_python_sdk_advanced_stream(cluster, resource, automatic_capture_id)
    return automatic_capture_id


def assert_python_sdk_advanced_stream(
    cluster: RegionalCluster,
    resource: Resource,
    automatic_capture_id: str,
) -> None:
    wait_for_routes(cluster, resource)
    client = python_stream_client(cluster)
    records = client.fetch(resource.name, 0, 0, limit=10).get("records")
    assert isinstance(records, list), records
    assert [record.get("envelope", {}).get("id") for record in records] == [
        "order-1",
        "advanced-transaction-1",
        "advanced-replica-1",
    ], records
    committed = client.transaction(resource.name, 0, "advanced-tx").get("transaction")
    aborted = client.transaction(resource.name, 0, "advanced-abort").get("transaction")
    assert isinstance(committed, dict) and committed.get("status") == "committed"
    assert isinstance(aborted, dict) and aborted.get("status") == "aborted"

    tiers = client.tier_objects(resource.name, 0).get("objects")
    assert isinstance(tiers, list) and len(tiers) == 1, tiers
    assert tiers[0].get("record_count") == 2, tiers
    manual = client.capture_artifact(resource.name, 0, "advanced-manual").get(
        "artifact"
    )
    assert isinstance(manual, dict) and manual.get("record_count") == 3, manual
    assert isinstance(manual.get("checksum_sha256"), str), manual
    automatic = client.capture_artifact(resource.name, 0, automatic_capture_id).get(
        "artifact"
    )
    assert isinstance(automatic, dict) and automatic.get("record_count") == 4, automatic
    schedule = client.capture_schedule(resource.name, 0, "advanced-automatic").get(
        "schedule"
    )
    assert isinstance(schedule, dict), schedule
    assert schedule.get("next_offset") == "5", schedule
    assert schedule.get("interval_ms") == "2678400000", schedule


def queue_result(document: dict[str, Any], expected_kind: str) -> dict[str, Any]:
    receipt = document.get("receipt")
    assert isinstance(receipt, dict), document
    outcome = receipt.get("outcome")
    assert isinstance(outcome, dict) and outcome.get("status") == "applied", document
    result = outcome.get("result")
    assert isinstance(result, dict) and result.get("kind") == expected_kind, document
    return result


def cache_result(document: dict[str, Any], expected_kind: str) -> dict[str, Any]:
    receipt = document.get("receipt")
    assert isinstance(receipt, dict), document
    outcome = receipt.get("outcome")
    assert isinstance(outcome, dict) and outcome.get("status") == "applied", document
    result = outcome.get("result")
    assert isinstance(result, dict) and result.get("kind") == expected_kind, document
    return result


def bus_result(document: dict[str, Any], expected_kind: str) -> dict[str, Any]:
    receipt = document.get("receipt")
    assert isinstance(receipt, dict), document
    outcome = receipt.get("outcome")
    assert isinstance(outcome, dict) and outcome.get("status") == "applied", document
    result = outcome.get("result")
    assert isinstance(result, dict) and result.get("kind") == expected_kind, document
    return result


def prove_python_sdk_native_bus_after_failover(
    cluster: RegionalCluster,
    resource: Resource,
) -> None:
    sdk_source = str(REPO_ROOT / "sdk/python/src")
    if sdk_source not in sys.path:
        sys.path.insert(0, sdk_source)
    epoch_sdk = importlib.import_module("epoch_sdk")
    client = epoch_sdk.RegionalBusClient(
        [f"http://127.0.0.1:{cluster.http_ports[node]}" for node in NODES],
        token=ADMIN_TOKEN,
        scope=epoch_sdk.RegionalScope("acme", "shop", "dev", "core"),
        timeout=2.0,
    )
    subscription = epoch_sdk.Subscription(
        "orders",
        epoch_sdk.SubscriptionTarget.pull(),
        filter=epoch_sdk.EventFilter(event_type_patterns=["order.*"]),
        delivery_policy=epoch_sdk.DeliveryPolicy(
            timeout_ms=1_000,
            max_in_flight=2,
            retry=epoch_sdk.DeliveryRetryPolicy(
                strategy="fixed",
                initial_delay_ms=0,
                max_delay_ms=0,
                jitter_percent=0,
                max_attempts=2,
            ),
        ),
    )
    bus_result(
        client.upsert_subscription(
            resource.name, 0, "python-bus-upsert-orders", subscription
        ),
        "subscription_upserted",
    )
    event = epoch_sdk.EventEnvelope(
        id="events-2",
        source="python-regional-sdk",
        event_type="order.created",
        payload={"id": 2},
        time_ms=2,
    )
    published = client.publish(resource.name, 0, "python-bus-publish-order-2", event)
    assert bus_result(published, "published").get("delivery_count") == 1, published
    replayed = client.publish(resource.name, 0, "python-bus-publish-order-2", event)
    assert replayed.get("receipt", {}).get("disposition") == "replayed", replayed

    archive = client.replay_archive(
        resource.name,
        0,
        from_ms=0,
        to_ms=(1 << 64) - 1,
        limit=10,
        filter=epoch_sdk.EventFilter(event_type_patterns=["order.*"]),
    )
    records = archive.get("records")
    assert isinstance(records, list) and [
        record.get("envelope", {}).get("id") for record in records
    ] == ["events-1", "events-2"], archive

    acquired = bus_result(
        client.acquire_deliveries(
            resource.name,
            0,
            "python-bus-acquire-order-2",
            subscription="orders",
            dispatcher="python-dispatcher",
            dispatcher_epoch=1,
            max_deliveries=1,
        ),
        "deliveries_acquired",
    )
    deliveries = acquired.get("deliveries")
    assert isinstance(deliveries, list) and len(deliveries) == 1, acquired
    first = deliveries[0]
    delivery_id = first.get("delivery_id")
    assert isinstance(delivery_id, str), first
    delivery_submissions = current_maintenance_submissions(cluster)

    def lease_expired() -> list[dict[str, Any]] | None:
        records = client.query_deliveries(
            resource.name,
            0,
            subscription="orders",
            state="pending",
            limit=10,
        ).get("records")
        if not isinstance(records, list) or len(records) != 1:
            return None
        if records[0].get("delivery_id") != delivery_id:
            return None
        return records

    wait_until("automatic Event Bus delivery-lease expiry", lease_expired)
    wait_for_maintenance_submission(cluster, delivery_submissions)
    reacquired = bus_result(
        client.acquire_deliveries(
            resource.name,
            0,
            "python-bus-reacquire-order-2",
            subscription="orders",
            dispatcher="python-dispatcher",
            dispatcher_epoch=1,
            max_deliveries=1,
        ),
        "deliveries_acquired",
    )["deliveries"][0]
    assert reacquired.get("delivery_id") == delivery_id, reacquired
    assert reacquired.get("attempt") == 2, reacquired
    bus_result(
        client.acknowledge_delivery(
            resource.name,
            0,
            "python-bus-ack-order-2",
            delivery_id,
            "python-dispatcher",
            1,
            reacquired["lease_token"],
        ),
        "delivery_acknowledged",
    )
    deliveries = client.query_deliveries(
        resource.name,
        0,
        subscription="orders",
        state="acknowledged",
        limit=10,
    ).get("records")
    assert isinstance(deliveries, list) and len(deliveries) == 1, deliveries
    assert deliveries[0].get("delivery_id") == delivery_id, deliveries
    assert len(deliveries[0].get("attempts", [])) == 2, deliveries

    bus_result(
        client.remove_subscription(
            resource.name, 0, "python-bus-remove-orders", "orders"
        ),
        "subscription_removed",
    )
    status = client.status(resource.name, 0)
    assert status.get("read_consistency") == "linearizable", status
    assert status.get("subscription_count") == "0", status
    assert status.get("acknowledged_delivery_count") == "1", status
    assert status.get("pending_delivery_count") == "0", status
    assert status.get("in_flight_delivery_count") == "0", status


def prove_python_sdk_native_cache_after_failover(
    cluster: RegionalCluster,
    resource: Resource,
) -> None:
    sdk_source = str(REPO_ROOT / "sdk/python/src")
    if sdk_source not in sys.path:
        sys.path.insert(0, sdk_source)
    epoch_sdk = importlib.import_module("epoch_sdk")
    client = epoch_sdk.RegionalCacheClient(
        [f"http://127.0.0.1:{cluster.http_ports[node]}" for node in NODES],
        token=ADMIN_TOKEN,
        scope=epoch_sdk.RegionalScope("acme", "shop", "dev", "core"),
        timeout=2.0,
    )

    initial = client.observe(resource.name, 0, "session-1")
    assert initial.get("read_consistency") == "linearizable", initial
    item = initial.get("observation", {}).get("item")
    assert isinstance(item, dict), initial
    assert item.get("value") == {"kind": "string", "value": "ready"}, initial
    assert item.get("version") == "1", initial

    set_profile = client.set(
        resource.name,
        0,
        "python-cache-set-profile-2",
        "profile",
        epoch_sdk.RegionalCacheValue.string("v2"),
    )
    cache_result(set_profile, "set")
    replayed = client.set(
        resource.name,
        0,
        "python-cache-set-profile-2",
        "profile",
        epoch_sdk.RegionalCacheValue.string("v2"),
    )
    assert replayed.get("receipt", {}).get("disposition") == "replayed", replayed

    cache_result(
        client.compare_and_set(
            resource.name,
            0,
            "python-cache-cas-session-1",
            "session-1",
            epoch_sdk.RegionalCacheExpectation.version(1),
            epoch_sdk.RegionalCacheValue.blob(b"ready-v2"),
        ),
        "compared_and_set",
    )
    incremented = cache_result(
        client.increment(
            resource.name,
            0,
            "python-cache-increment-visits",
            "visits",
            2,
            expected_version=0,
        ),
        "incremented",
    )
    assert incremented.get("value") == "2", incremented

    committed = cache_result(
        client.transaction(
            resource.name,
            0,
            "python-cache-values-transaction",
            4,
            [
                epoch_sdk.RegionalCacheMutation.set(
                    "typed-string", epoch_sdk.RegionalCacheValue.string("value")
                ),
                epoch_sdk.RegionalCacheMutation.set(
                    "typed-blob", epoch_sdk.RegionalCacheValue.blob(b"\x00\xff")
                ),
                epoch_sdk.RegionalCacheMutation.set(
                    "typed-counter", epoch_sdk.RegionalCacheValue.counter(-7)
                ),
                epoch_sdk.RegionalCacheMutation.set(
                    "typed-hash", epoch_sdk.RegionalCacheValue.hash({"role": "admin"})
                ),
                epoch_sdk.RegionalCacheMutation.set(
                    "typed-list", epoch_sdk.RegionalCacheValue.list(["a", "b"])
                ),
                epoch_sdk.RegionalCacheMutation.set(
                    "typed-set", epoch_sdk.RegionalCacheValue.set(["a", "b"])
                ),
                epoch_sdk.RegionalCacheMutation.set(
                    "typed-ranked",
                    epoch_sdk.RegionalCacheValue.sorted_set({"alice": 1.5}),
                ),
            ],
        ),
        "transaction_committed",
    )
    assert committed.get("revision") == "5", committed
    assert len(committed.get("results", [])) == 7, committed

    acquired = cache_result(
        client.acquire_lock(
            resource.name,
            0,
            "python-cache-acquire-critical",
            "critical",
            "python-worker",
            1,
            60_000,
        ),
        "lock_acquired",
    )
    lease_token = acquired.get("lease_token")
    assert isinstance(lease_token, str) and lease_token, acquired
    guard = epoch_sdk.RegionalCacheLockGuard(
        "critical", "python-worker", 1, lease_token
    )
    guarded_set = cache_result(
        client.set(
            resource.name,
            0,
            "python-cache-guarded-set",
            "protected",
            epoch_sdk.RegionalCacheValue.string("owned"),
            lock_guard=guard,
        ),
        "set",
    )
    protected_version = int(guarded_set["item"]["version"])

    renewed = cache_result(
        client.renew_lock(
            resource.name,
            0,
            "python-cache-renew-critical",
            "critical",
            "python-worker",
            1,
            lease_token,
            60_000,
        ),
        "lock_renewed",
    )
    renewed_token = renewed.get("lease_token")
    assert isinstance(renewed_token, str) and renewed_token != lease_token, renewed
    assert renewed.get("fencing_token") == acquired.get("fencing_token"), renewed
    renewed_guard = epoch_sdk.RegionalCacheLockGuard(
        "critical", "python-worker", 1, renewed_token
    )
    cache_result(
        client.delete(
            resource.name,
            0,
            "python-cache-guarded-delete",
            "protected",
            expected_version=protected_version,
            lock_guard=renewed_guard,
        ),
        "deleted",
    )
    cache_result(
        client.release_lock(
            resource.name,
            0,
            "python-cache-release-critical",
            "critical",
            "python-worker",
            1,
            renewed_token,
        ),
        "lock_released",
    )

    expiry_submissions = current_maintenance_submissions(cluster)
    cache_result(
        client.set(
            resource.name,
            0,
            "python-cache-set-ephemeral",
            "ephemeral",
            epoch_sdk.RegionalCacheValue.string("short"),
            ttl_ms=250,
        ),
        "set",
    )
    final = wait_until(
        "automatic Cache value expiry",
        lambda: (
            observed
            if (observed := client.observe(resource.name, 0, "ephemeral"))
            .get("observation", {})
            .get("item")
            is None
            else None
        ),
    )
    wait_for_maintenance_submission(cluster, expiry_submissions)
    assert final.get("read_consistency") == "linearizable", final
    assert final.get("observation", {}).get("item") is None, final

    status = client.status(resource.name, 0)
    assert status.get("eviction") == "all_keys_lru", status
    accessed = cache_result(
        client.get(resource.name, 0, "python-cache-get-profile", "profile"),
        "accessed",
    )
    assert accessed.get("item", {}).get("value") == {
        "kind": "string",
        "value": "v2",
    }, accessed
    batch = cache_result(
        client.atomic_batch(
            resource.name,
            0,
            "python-cache-admission-batch",
            10,
            [
                epoch_sdk.RegionalCacheMutation.set(
                    "batch-a", epoch_sdk.RegionalCacheValue.string("a")
                ),
                epoch_sdk.RegionalCacheMutation.set(
                    "batch-b", epoch_sdk.RegionalCacheValue.string("b")
                ),
            ],
        ),
        "transaction_committed",
    )
    assert batch.get("revision") == "11", batch
    admitted = cache_result(
        client.set(
            resource.name,
            0,
            "python-cache-evict-session",
            "batch-c",
            epoch_sdk.RegionalCacheValue.string("c"),
        ),
        "set",
    )
    assert admitted.get("evicted_keys") == ["session-1"], admitted
    assert (
        client.observe(resource.name, 0, "session-1").get("observation", {}).get("item")
        is None
    )

    cold = cache_result(
        client.set(
            resource.name,
            0,
            "python-cache-cold-profile",
            "cold-profile",
            epoch_sdk.RegionalCacheValue.string("archive"),
            storage_class="cold",
        ),
        "set",
    )
    assert cold.get("item", {}).get("storage_class") == "cold", cold
    cold_observation = client.observe(resource.name, 0, "cold-profile")
    assert (
        cold_observation.get("observation", {}).get("item", {}).get("storage_class")
        == "cold"
    ), cold_observation
    status = client.status(resource.name, 0)
    assert status.get("requested_durability") == "quorum_durable", status
    assert status.get("achieved_durability") == "quorum_durable", status
    assert status.get("max_memory_bytes") == "262144", status
    assert status.get("max_cold_bytes") == "262144", status
    assert int(status.get("retained_cold_bytes", "0")) > 0, status
    assert status.get("cold_storage_backend") == "local_fsync_file_read_path", status
    assert int(status.get("cold_read_count", "0")) >= 1, status
    assert (
        status.get("cold_read_latency_disclosure")
        == "observed_local_file_read_micros_not_an_slo"
    ), status

    backup = client.backup(resource.name, 0)
    assert backup.get("captured_revision") == "13", backup
    artifact = backup.get("artifact_base64")
    assert isinstance(artifact, str) and artifact, backup
    cache_result(
        client.set(
            resource.name,
            0,
            "python-cache-restore-temp",
            "restore-temp",
            epoch_sdk.RegionalCacheValue.string("remove-me"),
        ),
        "set",
    )
    restored = cache_result(
        client.restore(
            resource.name,
            0,
            "python-cache-restore-revision-13",
            artifact,
            13,
        ),
        "restored",
    )
    assert restored.get("restored_from_revision") == "13", restored
    assert (
        client.observe(resource.name, 0, "restore-temp")
        .get("observation", {})
        .get("item")
        is None
    )

    advanced_operations = [
        ("flags", "bitmap_set", {"bit": 7, "value": True}),
        ("unique-users", "cardinality_add", {"value": [117, 49], "precision": 8}),
        (
            "seen",
            "bloom_add",
            {"value": [111, 114, 100, 101, 114], "bit_count": 256, "hashes": 3},
        ),
        (
            "blocked",
            "cuckoo_add",
            {"value": [98, 111, 116], "bucket_count": 16, "bucket_size": 2},
        ),
        (
            "places",
            "geo_upsert",
            {
                "member": "blr",
                "point": {
                    "longitude_microdegrees": 77_594_600,
                    "latitude_microdegrees": 12_971_600,
                },
            },
        ),
        ("profile-json", "json_set", {"pointer": "/role", "value": "admin"}),
        (
            "profiles-index",
            "json_index_upsert",
            {
                "id": "user-1",
                "document": {"value": {"role": "admin", "active": True}},
                "indexed_pointers": ["/role"],
            },
        ),
        (
            "semantic-index",
            "vector_upsert",
            {
                "id": "doc-1",
                "document": {
                    "vector": [1.0, 0.0],
                    "text": "checkout order",
                    "metadata": {"tenant": "acme"},
                },
            },
        ),
    ]
    for index, (key, kind, fields) in enumerate(advanced_operations, start=1):
        transformed = cache_result(
            client.transform(
                resource.name,
                0,
                f"python-cache-advanced-{index}",
                key,
                epoch_sdk.RegionalCacheTransform(kind, fields),
            ),
            "transformed",
        )
        assert transformed.get("changed") is True, transformed

    assert client.query(resource.name, 0, "bitmap_get", {"key": "flags", "bit": 7}).get(
        "result"
    ) == {"kind": "bitmap", "value": True, "count": "1"}
    assert client.query(
        resource.name,
        0,
        "bloom_contains",
        {"key": "seen", "value": [111, 114, 100, 101, 114]},
    ).get("result") == {"kind": "membership", "contains": True}
    geo = client.query(
        resource.name,
        0,
        "geo_radius",
        {
            "key": "places",
            "center": {
                "longitude_microdegrees": 77_594_600,
                "latitude_microdegrees": 12_971_600,
            },
            "radius_meters": 1.0,
            "limit": 10,
        },
    )
    assert geo.get("result", {}).get("hits", [{}])[0].get("member") == "blr", geo
    json_hits = client.query(
        resource.name,
        0,
        "json_search",
        {"key": "profiles-index", "pointer": "/role", "value": "admin", "limit": 10},
    )
    assert json_hits.get("result", {}).get("hits", [{}])[0].get("id") == "user-1", (
        json_hits
    )
    vector_hits = client.query(
        resource.name,
        0,
        "vector_search",
        {
            "key": "semantic-index",
            "query_vector": [1.0, 0.0],
            "query_text": "checkout",
            "vector_weight": 0.8,
            "filters": {"tenant": "acme"},
            "limit": 10,
        },
    )
    assert vector_hits.get("result", {}).get("hits", [{}])[0].get("id") == "doc-1", (
        vector_hits
    )

    changes = client.changes(resource.name, 0, 1, limit=100)
    assert len(changes.get("changes", [])) >= 20, changes
    subscription = client.create_subscription(
        resource.name, 0, channels=["audit"], patterns=["orders.*"]
    )
    assert subscription.get("delivery_semantics") == "at_most_once", subscription
    assert subscription.get("node_affinity_required") is True, subscription
    subscription_id = subscription.get("subscription_id")
    assert isinstance(subscription_id, str), subscription
    published = client.publish(resource.name, 0, "audit", {"id": 1})
    assert published.get("delivered_subscriptions") == 1, published
    polled = client.poll_subscription(resource.name, 0, subscription_id, limit=10)
    assert polled.get("delivery_semantics") == "at_most_once", polled
    assert polled.get("messages", [{}])[0].get("payload") == {"id": 1}, polled
    deleted = client.delete_subscription(resource.name, 0, subscription_id)
    assert deleted.get("deleted") is True, deleted
    multiplexed = client.multiplex(
        resource.name,
        0,
        [
            epoch_sdk.RegionalCacheMultiplexMutation(
                "pipeline-profile",
                "python-cache-multiplex-profile",
                epoch_sdk.RegionalCacheMutation.set(
                    "pipeline-profile", epoch_sdk.RegionalCacheValue.string("ready")
                ),
            ),
            epoch_sdk.RegionalCacheMultiplexMutation(
                "pipeline-count",
                "python-cache-multiplex-count",
                epoch_sdk.RegionalCacheMutation.increment("pipeline-count", 1),
            ),
        ],
    )
    assert multiplexed.get("atomic") is False, multiplexed
    assert multiplexed.get("ordering") == "request_order_independent_outcomes", (
        multiplexed
    )
    assert [
        result.get("correlation_id") for result in multiplexed.get("results", [])
    ] == [
        "pipeline-profile",
        "pipeline-count",
    ], multiplexed


def prove_python_sdk_native_queue_after_failover(
    cluster: RegionalCluster,
    resource: Resource,
) -> None:
    sdk_source = str(REPO_ROOT / "sdk/python/src")
    if sdk_source not in sys.path:
        sys.path.insert(0, sdk_source)
    epoch_sdk = importlib.import_module("epoch_sdk")
    client = epoch_sdk.RegionalQueueClient(
        [f"http://127.0.0.1:{cluster.http_ports[node]}" for node in NODES],
        token=ADMIN_TOKEN,
        scope=epoch_sdk.RegionalScope("acme", "shop", "dev", "core"),
        timeout=2.0,
    )
    event = epoch_sdk.EventEnvelope(
        id="jobs-2",
        source="python-regional-sdk",
        event_type="job.created",
        payload={"id": 2},
        time_ms=2,
    )
    committed = client.enqueue(resource.name, 0, "python-sdk-enqueue-2", event)
    queue_result(committed, "enqueued")
    replayed = client.enqueue(resource.name, 0, "python-sdk-enqueue-2", event)
    assert replayed.get("receipt", {}).get("disposition") == "replayed", replayed

    acquired = client.acquire(
        resource.name,
        0,
        "python-sdk-acquire-2",
        consumer="python-worker",
        consumer_epoch=1,
        max_messages=2,
        max_in_flight=2,
        visibility_timeout_ms=5_000,
    )
    deliveries = queue_result(acquired, "acquired").get("deliveries")
    assert isinstance(deliveries, list) and len(deliveries) == 2, acquired
    by_message = {
        delivery.get("message_id"): delivery
        for delivery in deliveries
        if isinstance(delivery, dict)
    }
    assert set(by_message) == {"jobs-1", "jobs-2"}, acquired

    renewed = client.extend_lease(
        resource.name,
        0,
        "python-sdk-extend-2",
        "python-worker",
        1,
        by_message["jobs-1"]["lease_token"],
        60_000,
    )
    renewed_token = queue_result(renewed, "lease_extended").get("lease_token")
    assert isinstance(renewed_token, str), renewed
    queue_result(
        client.acknowledge(
            resource.name,
            0,
            "python-sdk-ack-1",
            "python-worker",
            1,
            renewed_token,
        ),
        "acknowledged",
    )
    timer_submissions = current_maintenance_submissions(cluster)
    queue_result(
        client.release(
            resource.name,
            0,
            "python-sdk-release-2",
            "python-worker",
            1,
            by_message["jobs-2"]["lease_token"],
            500,
            "retry once",
        ),
        "released",
    )

    def retry_ready() -> dict[str, Any] | None:
        counts = client.counts(resource.name, 0).get("counts")
        if not isinstance(counts, dict):
            return None
        if counts.get("scheduled") != "0" or counts.get("ready") != "1":
            return None
        return counts

    wait_until("automatic Queue retry scheduling", retry_ready)
    wait_for_maintenance_submission(cluster, timer_submissions)

    reacquired = client.acquire(
        resource.name,
        0,
        "python-sdk-reacquire-2",
        consumer="python-worker",
        consumer_epoch=1,
        max_messages=1,
        max_in_flight=2,
    )
    redelivery = queue_result(reacquired, "acquired")["deliveries"][0]
    rejected = client.reject(
        resource.name,
        0,
        "python-sdk-reject-2",
        "python-worker",
        1,
        redelivery["lease_token"],
        "poison",
    )
    history_id = queue_result(rejected, "dead_lettered").get("dead_letter_history_id")
    assert isinstance(history_id, str) and history_id.isdecimal(), rejected
    dead_letters = client.dead_letters(resource.name, 0, limit=10)
    records = dead_letters.get("records")
    assert isinstance(records, list) and records[-1].get("history_id") == history_id, (
        dead_letters
    )

    queue_result(
        client.redrive(
            resource.name,
            0,
            "python-sdk-redrive-2",
            "jobs-2",
            int(history_id),
        ),
        "redriven",
    )
    final_acquire = client.acquire(
        resource.name,
        0,
        "python-sdk-final-acquire-2",
        consumer="python-worker",
        consumer_epoch=1,
        max_messages=1,
        max_in_flight=2,
    )
    final_delivery = queue_result(final_acquire, "acquired")["deliveries"][0]
    queue_result(
        client.acknowledge(
            resource.name,
            0,
            "python-sdk-final-ack-2",
            "python-worker",
            1,
            final_delivery["lease_token"],
        ),
        "acknowledged",
    )
    counts = client.counts(resource.name, 0).get("counts")
    assert isinstance(counts, dict), counts
    assert counts.get("ready") == "0" and counts.get("in_flight") == "0", counts
    assert counts.get("acknowledged") == "2" and counts.get("dead_lettered") == "0", (
        counts
    )
    flow = client.consumer_flow(resource.name, 0, "python-worker").get("flow")
    assert isinstance(flow, dict) and flow.get("in_flight") == "0", flow
    redrives = client.redrives(resource.name, 0, limit=10).get("records")
    assert isinstance(redrives, list) and len(redrives) == 1, redrives


def prove_python_sdk_advanced_queue_after_failover(
    cluster: RegionalCluster,
    resource: Resource,
) -> None:
    sdk_source = str(REPO_ROOT / "sdk/python/src")
    if sdk_source not in sys.path:
        sys.path.insert(0, sdk_source)
    epoch_sdk = importlib.import_module("epoch_sdk")
    client = epoch_sdk.RegionalQueueClient(
        [f"http://127.0.0.1:{cluster.http_ports[node]}" for node in NODES],
        token=ADMIN_TOKEN,
        scope=epoch_sdk.RegionalScope("acme", "shop", "dev", "core"),
        timeout=2.0,
    )

    # Remove the campaign's seed messages so every assertion below names its
    # exact source. This also proves ordinary acquisitions after leader loss.
    for queue_name in (resource.name, FAILED_QUEUE.name):
        drained = client.acquire(
            queue_name,
            0,
            f"advanced-drain-{queue_name}",
            consumer="advanced-drain",
            consumer_epoch=1,
            max_messages=100,
            max_in_flight=100,
        )
        for delivery in queue_result(drained, "acquired").get("deliveries", []):
            queue_result(
                client.acknowledge(
                    queue_name,
                    0,
                    f"advanced-drain-ack-{queue_name}-{delivery['message_id']}",
                    "advanced-drain",
                    1,
                    delivery["lease_token"],
                ),
                "acknowledged",
            )

    session_event = epoch_sdk.EventEnvelope(
        id="advanced-session-1",
        source="python-regional-sdk",
        event_type="job.requested",
        payload={"account": 7},
        time_ms=10,
        dedupe_id="advanced-dedupe-1",
    )
    queue_result(
        client.enqueue(
            resource.name,
            0,
            "advanced-session-enqueue",
            session_event,
            session_id="account-7",
            correlation_id="correlation-7",
            reply_to="temporary-replies",
        ),
        "enqueued",
    )
    duplicate_event = epoch_sdk.EventEnvelope(
        id="advanced-session-duplicate",
        source="python-regional-sdk",
        event_type="job.requested",
        payload={"account": 7},
        time_ms=11,
        dedupe_id="advanced-dedupe-1",
    )
    duplicate = queue_result(
        client.enqueue(
            resource.name,
            0,
            "advanced-session-dedupe",
            duplicate_event,
            session_id="account-7",
            correlation_id="correlation-7",
            reply_to="temporary-replies",
        ),
        "enqueued",
    )
    assert duplicate.get("duplicate") is True, duplicate
    correlated = client.correlation(resource.name, 0, "correlation-7").get("messages")
    assert isinstance(correlated, list) and len(correlated) == 1, correlated

    ordinary = client.acquire(
        resource.name,
        0,
        "advanced-ordinary-excludes-session",
        consumer="ordinary-worker",
        consumer_epoch=1,
        max_messages=1,
        max_in_flight=1,
    )
    assert queue_result(ordinary, "acquired").get("deliveries") == [], ordinary
    session = queue_result(
        client.acquire(
            resource.name,
            0,
            "advanced-session-acquire",
            consumer="session-worker",
            consumer_epoch=1,
            max_messages=1,
            max_in_flight=2,
            visibility_timeout_ms=5_000,
            session_id="account-7",
        ),
        "session_acquired",
    )
    session_token = session.get("session_lock_token")
    deliveries = session.get("deliveries")
    assert isinstance(session_token, str) and isinstance(deliveries, list), session
    assert deliveries[0].get("message_id") == "advanced-session-1", session
    renewed = queue_result(
        client.renew_session_lock(
            resource.name,
            0,
            "advanced-session-renew",
            "session-worker",
            1,
            session_token,
            1_000,
        ),
        "session_lock_renewed",
    )
    queue_result(
        client.acknowledge(
            resource.name,
            0,
            "advanced-session-ack",
            "session-worker",
            1,
            deliveries[0]["lease_token"],
        ),
        "acknowledged",
    )
    queue_result(
        client.release_session_lock(
            resource.name,
            0,
            "advanced-session-release",
            "session-worker",
            1,
            renewed["session_lock_token"],
        ),
        "session_lock_released",
    )

    deferred_event = epoch_sdk.EventEnvelope(
        id="advanced-deferred-1",
        source="python-regional-sdk",
        event_type="job.requested",
        payload={"deferred": True},
        time_ms=12,
    )
    queue_result(
        client.enqueue(resource.name, 0, "advanced-deferred-enqueue", deferred_event),
        "enqueued",
    )
    deferred_delivery = queue_result(
        client.acquire(
            resource.name,
            0,
            "advanced-deferred-acquire",
            consumer="defer-worker",
            consumer_epoch=1,
            max_messages=1,
            max_in_flight=1,
        ),
        "acquired",
    )["deliveries"][0]
    queue_result(
        client.defer(
            resource.name,
            0,
            "advanced-defer",
            "defer-worker",
            1,
            deferred_delivery["lease_token"],
            "awaiting dependency",
        ),
        "deferred",
    )
    exact = queue_result(
        client.receive_deferred(
            resource.name,
            0,
            "advanced-deferred-receive",
            "advanced-deferred-1",
            "defer-worker",
            1,
        ),
        "deferred_received",
    )["delivery"]
    queue_result(
        client.acknowledge(
            resource.name,
            0,
            "advanced-deferred-ack",
            "defer-worker",
            1,
            exact["lease_token"],
        ),
        "acknowledged",
    )

    poison = epoch_sdk.EventEnvelope(
        id="advanced-poison-1",
        source="python-regional-sdk",
        event_type="job.poison",
        payload={"poison": True},
        time_ms=13,
    )
    queue_result(
        client.enqueue(resource.name, 0, "advanced-poison-enqueue", poison), "enqueued"
    )
    poison_delivery = queue_result(
        client.acquire(
            resource.name,
            0,
            "advanced-poison-acquire",
            consumer="poison-worker",
            consumer_epoch=1,
            max_messages=1,
            max_in_flight=1,
        ),
        "acquired",
    )["deliveries"][0]
    queue_result(
        client.reject(
            resource.name,
            0,
            "advanced-poison-reject",
            "poison-worker",
            1,
            poison_delivery["lease_token"],
            "poison",
        ),
        "dead_lettered",
    )

    def forwarded() -> dict[str, Any] | None:
        outbox = client.dead_letter_forwards(resource.name, 0, limit=10).get("records")
        target_counts = client.counts(FAILED_QUEUE.name, 0).get("counts")
        if outbox != [] or not isinstance(target_counts, dict):
            return None
        return target_counts if target_counts.get("ready") == "1" else None

    wait_until("Queue dead-letter forwarding after leader loss", forwarded)
    forwarded_delivery = queue_result(
        client.acquire(
            FAILED_QUEUE.name,
            0,
            "advanced-forwarded-acquire",
            consumer="failed-worker",
            consumer_epoch=1,
            max_messages=1,
            max_in_flight=1,
        ),
        "acquired",
    )["deliveries"][0]
    assert forwarded_delivery.get("message_id") == "advanced-poison-1", (
        forwarded_delivery
    )
    queue_result(
        client.acknowledge(
            FAILED_QUEUE.name,
            0,
            "advanced-forwarded-ack",
            "failed-worker",
            1,
            forwarded_delivery["lease_token"],
        ),
        "acknowledged",
    )
    advanced = client.advanced_status(resource.name, 0).get("advanced")
    assert (
        isinstance(advanced, dict) and advanced.get("pending_dead_letter_forwards") == 0
    ), advanced


def run_campaign(cluster: RegionalCluster) -> dict[str, Any]:
    cluster.start()
    wait_for_nodes(cluster)
    wait_for_topology(cluster, 1)
    cluster.start_control()
    create_managed_resource(cluster, MANAGED_RESOURCE)
    wait_for_managed_placement(cluster, MANAGED_RESOURCE, "ready", 3)
    assert_managed_governance(cluster, MANAGED_RESOURCE, MANAGED_STREAM_SHARDS)
    wait_for_topology(cluster, 1 + MANAGED_STREAM_SHARDS)
    prove_capacity_rejection(cluster)
    write_profile(cluster, MANAGED_RESOURCE, 1)
    wait_for_profile_apply(cluster, MANAGED_RESOURCE, 1)
    control_audit_before_restart = cluster.control_audit_records()
    assert control_audit_before_restart
    cluster.crash_control()
    cluster.start_control()
    control_audit_after_restart = cluster.control_audit_records()
    assert control_audit_after_restart[: len(control_audit_before_restart)] == (
        control_audit_before_restart
    )
    assert len(control_audit_after_restart) > len(control_audit_before_restart)
    replay_managed_resource(cluster, MANAGED_RESOURCE)
    wait_for_managed_placement(cluster, MANAGED_RESOURCE, "ready", 3)
    assert_managed_governance(cluster, MANAGED_RESOURCE, MANAGED_STREAM_SHARDS)
    wait_for_profile_apply(cluster, MANAGED_RESOURCE, 1)
    for resource in RESOURCES:
        if resource.kind == "cache":
            create_managed_cache(cluster, resource)
        else:
            create_resource(cluster, resource)
        write_profile(cluster, resource, 1)
        wait_for_profile_apply(cluster, resource, 1)
    expected_resources = len(RESOURCES) + 1
    expected_tablets = expected_resources + MANAGED_STREAM_SHARDS - 1
    wait_for_topology(cluster, 1 + expected_tablets)
    pre_fault_catalog_digest = wait_for_catalog(
        cluster, expected_resources, expected_tablets
    )
    wait_for_automatic_checkpoints(cluster, 1 + expected_tablets, True)

    stream = MANAGED_RESOURCE
    old_leader, old_term = wait_for_routes(cluster, stream)
    cluster.stop_node(old_leader)
    survivors = tuple(node for node in NODES if node != old_leader)
    wait_for_managed_placement(cluster, MANAGED_RESOURCE, "degraded", 2)
    new_leader, new_term = wait_for_routes(cluster, stream, survivors)
    assert new_leader != old_leader
    assert new_term > old_term
    prove_python_sdk_native_stream_after_failover(cluster, stream)
    wait_for_profile_apply(cluster, stream, 11, survivors)
    wait_for_profile_apply(cluster, stream, 5, survivors, shard=1)
    wait_for_profile_apply(cluster, stream, 4, survivors, shard=2)

    cluster.start_node(old_leader)
    wait_for_nodes(cluster)
    wait_for_profile_recovery(cluster, stream, 11)
    wait_for_profile_recovery(cluster, stream, 5, shard=1)
    wait_for_profile_recovery(cluster, stream, 4, shard=2)
    assert_python_sdk_consumer_session(cluster, stream)
    assert_python_sdk_stream_batch(cluster, stream)
    assert_python_sdk_fenced_consumption(cluster, stream)
    wait_for_managed_placement(cluster, MANAGED_RESOURCE, "ready", 3)
    assert_managed_governance(cluster, MANAGED_RESOURCE, MANAGED_STREAM_SHARDS)
    for resource in RESOURCES:
        wait_for_profile_apply(cluster, resource, 1)
    advanced_capture_id = prove_python_sdk_advanced_stream(cluster, ADVANCED_STREAM)

    queue = next(resource for resource in RESOURCES if resource.kind == "queue")
    queue_old_leader, queue_old_term = wait_for_routes(cluster, queue)
    cluster.stop_node(queue_old_leader)
    queue_survivors = tuple(node for node in NODES if node != queue_old_leader)
    queue_new_leader, queue_new_term = wait_for_routes(cluster, queue, queue_survivors)
    assert queue_new_leader != queue_old_leader
    assert queue_new_term > queue_old_term
    prove_python_sdk_native_queue_after_failover(cluster, queue)
    wait_for_profile_apply(cluster, queue, 12, queue_survivors)
    cluster.start_node(queue_old_leader)
    wait_for_nodes(cluster)
    wait_for_profile_recovery(cluster, queue, 12)

    # A healthy HTTP endpoint is not yet proof that every Raft group has
    # caught up. Close the previous recovery window before faulting the next
    # group's leader so the campaign remains a sequence of single-node faults.
    wait_for_profile_recovery(cluster, ADVANCED_QUEUE, 1)
    wait_for_profile_recovery(cluster, FAILED_QUEUE, 1)

    advanced_queue_old_leader, advanced_queue_old_term = wait_for_routes(
        cluster, ADVANCED_QUEUE
    )
    cluster.stop_node(advanced_queue_old_leader)
    advanced_queue_survivors = tuple(
        node for node in NODES if node != advanced_queue_old_leader
    )
    advanced_queue_new_leader, advanced_queue_new_term = wait_for_routes(
        cluster, ADVANCED_QUEUE, advanced_queue_survivors
    )
    assert advanced_queue_new_leader != advanced_queue_old_leader
    assert advanced_queue_new_term > advanced_queue_old_term
    # The advanced Queue proof also drains and redrives the independent DLQ.
    # Its Raft group may elect a different survivor, so prove both routes are
    # stable before asking the SDK to execute the multi-group workflow.
    wait_for_routes(cluster, FAILED_QUEUE, advanced_queue_survivors)
    prove_python_sdk_advanced_queue_after_failover(cluster, ADVANCED_QUEUE)
    advanced_queue_applied = wait_for_profile_convergence(
        cluster, ADVANCED_QUEUE, 20, advanced_queue_survivors
    )
    failed_queue_applied = wait_for_profile_convergence(
        cluster, FAILED_QUEUE, 3, advanced_queue_survivors
    )
    cluster.start_node(advanced_queue_old_leader)
    wait_for_nodes(cluster)
    wait_for_profile_recovery(cluster, ADVANCED_QUEUE, advanced_queue_applied)
    wait_for_profile_recovery(cluster, FAILED_QUEUE, failed_queue_applied)

    cache = next(resource for resource in RESOURCES if resource.kind == "cache")
    wait_for_profile_recovery(cluster, cache, 1)
    cache_old_leader, cache_old_term = wait_for_routes(cluster, cache)
    cluster.stop_node(cache_old_leader)
    cache_survivors = tuple(node for node in NODES if node != cache_old_leader)
    cache_new_leader, cache_new_term = wait_for_routes(cluster, cache, cache_survivors)
    assert cache_new_leader != cache_old_leader
    assert cache_new_term > cache_old_term
    prove_python_sdk_native_cache_after_failover(cluster, cache)
    wait_for_profile_apply(cluster, cache, 28, cache_survivors)
    cluster.start_node(cache_old_leader)
    wait_for_nodes(cluster)
    wait_for_profile_recovery(cluster, cache, 28)

    bus = next(resource for resource in RESOURCES if resource.kind == "event-bus")
    wait_for_profile_recovery(cluster, bus, 1)
    bus_old_leader, bus_old_term = wait_for_routes(cluster, bus)
    cluster.stop_node(bus_old_leader)
    bus_survivors = tuple(node for node in NODES if node != bus_old_leader)
    bus_new_leader, bus_new_term = wait_for_routes(cluster, bus, bus_survivors)
    assert bus_new_leader != bus_old_leader
    assert bus_new_term > bus_old_term
    prove_python_sdk_native_bus_after_failover(cluster, bus)
    wait_for_profile_apply(cluster, bus, 8, bus_survivors)
    cluster.start_node(bus_old_leader)
    wait_for_nodes(cluster)
    wait_for_profile_recovery(cluster, bus, 8)

    wait_for_automatic_checkpoints(cluster, 1 + expected_tablets, False)

    node_audit_before_restart = cluster.node_audit_records(1)
    assert node_audit_before_restart
    cluster.crash_all()
    wait_for_control_catalog_unavailable(cluster)
    cluster.restart_all()
    wait_for_nodes(cluster)
    node_audit_after_restart = cluster.node_audit_records(1)
    assert node_audit_after_restart[: len(node_audit_before_restart)] == (
        node_audit_before_restart
    )
    assert len(node_audit_after_restart) > len(node_audit_before_restart)
    recovered_catalog_digest = wait_for_catalog(
        cluster, expected_resources, expected_tablets
    )
    wait_for_profile_apply(cluster, stream, 11)
    wait_for_profile_apply(cluster, stream, 5, shard=1)
    wait_for_profile_apply(cluster, stream, 4, shard=2)
    # Health, Catalog convergence, and local data-state reads are deliberately
    # available before a restarted Raft group has elected a writable leader.
    # Close that recovery window explicitly before exercising SDK operations.
    wait_for_routes(cluster, stream)
    wait_for_managed_placement(cluster, MANAGED_RESOURCE, "ready", 3)
    assert_python_sdk_consumer_session(cluster, stream)
    assert_python_sdk_stream_batch(cluster, stream)
    assert_python_sdk_fenced_consumption(cluster, stream)
    for resource in RESOURCES:
        if resource == ADVANCED_STREAM:
            wait_for_profile_convergence(cluster, resource, 16)
            assert_python_sdk_advanced_stream(cluster, resource, advanced_capture_id)
            continue
        if resource == ADVANCED_QUEUE:
            wait_for_profile_convergence(cluster, resource, advanced_queue_applied)
            continue
        if resource == FAILED_QUEUE:
            wait_for_profile_convergence(cluster, resource, failed_queue_applied)
            continue
        expected = (
            12
            if resource == queue
            else 28
            if resource == cache
            else 8
            if resource == bus
            else 1
        )
        wait_for_profile_apply(cluster, resource, expected)
    wait_for_automatic_checkpoints(cluster, 1 + expected_tablets, False)
    return {
        "schema": RESULT_SCHEMA,
        "status": "passed",
        "profiles": ["cache", "stream", "queue", "event-bus"],
        "faults": list(RESULT_FAULTS),
        "invariants": {name: True for name in RESULT_INVARIANTS},
        "observations": {
            "catalog_digest_before_faults": pre_fault_catalog_digest,
            "catalog_digest_after_reopen": recovered_catalog_digest,
            "resources": expected_resources,
            "tablets": expected_tablets,
            "physical_nodes": len(NODES),
            "control_audit_records": len(control_audit_after_restart),
            "node_audit_records": len(node_audit_after_restart),
        },
    }


def write_result_evidence(result: dict[str, Any]) -> None:
    configured = os.environ.get("EPOCH_REGIONAL_RESULT_PATH")
    if not configured:
        return
    destination = Path(configured)
    if destination.exists():
        raise AssertionError(f"refusing to overwrite regional evidence: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    encoded = (
        json.dumps(
            result,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        + b"\n"
    )
    temporary = destination.with_name(f".{destination.name}.{os.getpid()}.tmp")
    descriptor = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL,
        0o600,
    )
    try:
        with os.fdopen(descriptor, "wb") as output:
            output.write(encoded)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, destination)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def main() -> int:
    cluster = RegionalCluster()
    failed = False
    result: dict[str, Any] | None = None
    try:
        result = run_campaign(cluster)
    except BaseException:
        failed = True
        cluster.capture_failure()
        raise
    finally:
        cluster.close()
    if not failed:
        assert result is not None
        write_result_evidence(result)
        print(
            "Epoch Go-to-Rust regional catalog/BFF/four-profile/failover/"
            "Stream-batch-session-state-services-Queue-Cache-and-Bus-SDK/"
            "control-SIGKILL/all-node recovery container campaign passed."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
