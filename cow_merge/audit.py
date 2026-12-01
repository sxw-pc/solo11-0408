"""Recompute a published merge from retained source and contract evidence."""

from __future__ import annotations

import json
import sqlite3

from .conflict import recompute
from .replication import ReplicaGroup, replica_publication_audit
from .store import digest, row


def audit_replicas(group: ReplicaGroup, merge_id: str,
                   mount_volume: str | None = None,
                   mount_version: str | None = None) -> dict:
    """Audit one logical publication against real replica commit evidence.

    Every mountable claim is checked against a committed decision and blocks
    that recompute to it; a replica with only a prepare is reported as
    ``pending_commit`` and counted as not mountable.  When a mount is
    requested the mounted content must equal the committed volume content.
    """
    replication = replica_publication_audit(group, merge_id)
    if not replication["decisions"]:
        replication = {**replication, "decision": "unpublished",
                       "reason": "no coordinator decision for this merge"}
    result = {"action": "audit", "merge_id": merge_id,
              "decision": replication["decision"],
              "reason": replication["reason"], "checks": replication["checks"],
              "decisions": replication["decisions"]}
    if mount_volume is not None and mount_version is not None:
        if replication["decision"] == "unpublished":
            return result
        logical_id = f"{mount_volume}/{mount_version}"
        matched = [item for item in replication["decisions"].values()
                   if item["logical_id"] == logical_id]
        if not matched:
            result.update(decision="untrusted",
                          reason="no decision record for the mounted version")
            return result
        content_digest = matched[0]["result_digest"]
        claims = {}
        for name in group.available():
            view = group.replicas[name]
            version_row = row(view, "SELECT * FROM replica_versions WHERE replica=?"
                              " AND volume=? AND version=?",
                              (name, mount_volume, mount_version))
            mounted = row(view, "SELECT * FROM replica_mounts WHERE replica=?"
                          " AND volume=? AND version=?",
                          (name, mount_volume, mount_version))
            claims[name] = {
                "holds_commit": bool(row(view, "SELECT 1 FROM replica_decisions"
                                         " WHERE replica=? AND logical_id=?"
                                         " AND state='committed'",
                                         (name, logical_id))),
                "blocks_match": bool(version_row and digest(
                    json.loads(version_row["blocks_json"])) == content_digest),
                "mounted": bool(mounted and mounted["content_digest"]
                                == content_digest),
                "mounted_digest": mounted["content_digest"] if mounted else None,
            }
        mount_check = all(
            not claim["mounted"] or (claim["holds_commit"]
                                     and claim["blocks_match"])
            for claim in claims.values())
        result["mount"] = {"logical_id": logical_id,
                           "content_digest": content_digest,
                           "replicas": claims,
                           "checks": {"mounted_content_matches": mount_check}}
        if not mount_check:
            result.update(decision="untrusted",
                          reason="mount claim differs from commit evidence")
    return result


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
