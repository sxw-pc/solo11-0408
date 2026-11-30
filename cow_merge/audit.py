"""Recompute a published merge from retained source and contract evidence."""

from __future__ import annotations

import json
import sqlite3

from .conflict import recompute
from .store import digest, row


def audit(db: sqlite3.Connection, merge_id: str) -> dict:
    contract = row(db, "SELECT * FROM merge_contracts WHERE merge_id=?", (merge_id,))
    tx = row(db, "SELECT * FROM merge_transactions WHERE merge_id=?", (merge_id,))
    if not contract:
        return {"merge_id": merge_id, "decision": "unknown",
                "reason": "contract evidence missing"}
    if not tx:
        return {"merge_id": merge_id, "decision": "unpublished",
                "reason": "no candidate transaction", "contract_state": contract["state"]}
    current = recompute(db, merge_id)
    saved_blocks = json.loads(tx["blocks_json"])
    saved_digest = digest(saved_blocks)
    checks = {
        "contract_ready": current["state"] == "ready",
        "source_unchanged": current["source_digest"] == tx["source_digest"],
        "candidate_checksum": saved_digest == tx["result_digest"],
        "recomputed_checksum": digest(current["blocks"]) == tx["result_digest"],
    }
    published = row(db, "SELECT * FROM published_versions WHERE merge_id=?", (merge_id,))
    if tx["state"] == "published":
        checks["published_row"] = bool(published and published["state"] == "mountable")
        checks["published_checksum"] = bool(
            published and published["content_digest"] == tx["result_digest"]
            and digest(json.loads(published["blocks_json"])) == tx["result_digest"])
    elif tx["state"] == "rolled_back":
        checks["rollback_visibility"] = not published or published["state"] == "rolled_back"
    decision = "verified" if all(checks.values()) else "untrusted"
    return {
        "merge_id": merge_id, "volume": tx["volume"],
        "candidate_version": tx["candidate_version"],
        "transaction_state": tx["state"], "decision": decision,
        "reason": "all persisted evidence recomputes" if decision == "verified"
                  else "stored and recomputed evidence disagree",
        "checks": checks, "source_digest": tx["source_digest"],
        "result_digest": tx["result_digest"],
    }
