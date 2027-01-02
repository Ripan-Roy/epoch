"""Receipt contract for create-only requests to the Go management HTTP API."""

from __future__ import annotations

import json
from typing import Any


def matches_create(
    request: dict[str, Any], response: Any, *, require_replay: bool = False
) -> bool:
    # The Catalog may reconstruct the applied result before the first HTTP
    # reply. This is still a creation, but the handler reports a replay as 200.
    if response.status not in (200, 201) or (require_replay and response.status != 200):
        return False
    receipt = response.document
    if not isinstance(receipt, dict):
        return False
    resource = receipt.get("resource")
    # Compare JSON types too: Python considers True == 1. Reconciliation may
    # change observed status, but never the desired state in the create receipt.
    return (
        receipt.get("created") is True
        and receipt.get("changed") is True
        and receipt.get("replayed") is (response.status == 200)
        and isinstance(resource, dict)
        and json.dumps(
            {key: value for key, value in resource.items() if key != "status"},
            sort_keys=True,
        )
        == json.dumps({**request["resource"], "generation": 1}, sort_keys=True)
    )
