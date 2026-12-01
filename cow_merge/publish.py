"""Candidate preparation, publish, rollback, and mountability decisions."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from .branch import ensure_base_entries
from .conflict import recompute
from .store import canonical, digest, record, report, row, transaction


def publish(db: sqlite3.Connection, request: dict[str, Any]) -> dict:
    merge_id = str(request["merge_id"])
    candidate_version = str(request["candidate_version"])
    pause = bool(request.get("pause_before_commit", False))
    contract = row(db, "SELECT * FROM merge_contracts WHERE merge_id=?", (merge_id,))
    if not contract:
        decision, reason = "blocked", "merge contract does not exist"
        volume = str(request.get("volume", ""))
        current = None
    else:
        volume = contract["volume"]
        current = recompute(db, merge_id)
        decision = current["state"]
        reason = current["reason"]
    with transaction(db):
        old = row(db, "SELECT * FROM merge_transactions WHERE merge_id=?", (merge_id,))
        version = row(db, "SELECT * FROM published_versions WHERE volume=? AND version=?",
                      (volume, candidate_version))
        if old and old["candidate_version"] != candidate_version:
            decision, reason = "rejected", "merge id already uses another candidate version"
        elif old and old["state"] == "rolled_back":
            decision, reason = "rejected", "rolled-back candidate cannot be republished"
        elif version and version["merge_id"] != merge_id:
            decision, reason = "rejected", "candidate version belongs to another merge"
        elif old and old["state"] == "published":
            decision, reason = "published", "idempotent publish replay"
        elif current and current["state"] == "ready":
            if old and old["source_digest"] != current["source_digest"]:
                decision, reason = "stale", "source changed after candidate was prepared"
            elif pause:
                db.execute("INSERT INTO merge_transactions"
                           "(merge_id,volume,candidate_version,source_digest,result_digest,"
                           "blocks_json,state,reason) VALUES (?,?,?,?,?,?,'prepared',?)"
                           " ON CONFLICT(merge_id) DO UPDATE SET state='prepared',reason=excluded.reason",
                           (merge_id, volume, candidate_version, current["source_digest"],
                            digest(current["blocks"]), canonical(current["blocks"]),
                            "candidate retained for resume"))
                decision, reason = "prepared", "candidate retained for resume"
            elif not old or old["state"] in {"prepared", "blocked"}:
                result_digest = digest(current["blocks"])
                if old and old["result_digest"] != result_digest:
                    decision, reason = "invalid", "candidate checksum changed before commit"
                else:
                    db.execute("INSERT INTO merge_transactions"
                               "(merge_id,volume,candidate_version,source_digest,result_digest,"
                               "blocks_json,state,reason) VALUES (?,?,?,?,?,?,'published',?)"
                               " ON CONFLICT(merge_id) DO UPDATE SET state='published',reason=excluded.reason",
                               (merge_id, volume, candidate_version, current["source_digest"],
                                result_digest, canonical(current["blocks"]), "atomic publish"))
                    db.execute("INSERT INTO published_versions"
                               "(volume,version,merge_id,blocks_json,content_digest,state)"
                               " VALUES (?,?,?,?,?,'mountable')"
                               " ON CONFLICT(volume,version) DO UPDATE SET"
                               " blocks_json=excluded.blocks_json,content_digest=excluded.content_digest,"
                               " state='mountable'",
                               (volume, candidate_version, merge_id,
                                canonical(current["blocks"]), result_digest))
                    ensure_base_entries(db, volume, candidate_version,
                                        blocks=current["blocks"])
                    decision, reason = "published", "candidate atomically published"
        else:
            decision = current["state"] if current else decision
            if current:
                reason = current["reason"]
        evidence_id = record(db, "publish", merge_id, request, decision, reason,
                             {"candidate_version": candidate_version,
                              "source_digest": current["source_digest"] if current else None})
    saved = row(db, "SELECT state,result_digest FROM merge_transactions WHERE merge_id=?", (merge_id,))
    return report(db, "publish", merge_id, decision, reason, evidence_id,
                  volume=volume, candidate_version=candidate_version,
                  transaction_state=saved["state"] if saved else None,
                  result_digest=saved["result_digest"] if saved else None)


def rollback(db: sqlite3.Connection, request: dict[str, Any]) -> dict:
    merge_id = str(request["merge_id"])
    with transaction(db):
        tx = row(db, "SELECT * FROM merge_transactions WHERE merge_id=?", (merge_id,))
        if not tx:
            decision, reason = "rejected", "no candidate to roll back"
            volume, version = "", ""
        else:
            volume, version = tx["volume"], tx["candidate_version"]
            if tx["state"] == "rolled_back":
                decision, reason = "rolled_back", "idempotent rollback replay"
            else:
                db.execute("UPDATE merge_transactions SET state='rolled_back',"
                           " reason='operator rollback' WHERE merge_id=?", (merge_id,))
                db.execute("UPDATE published_versions SET state='rolled_back'"
                           " WHERE merge_id=?", (merge_id,))
                decision, reason = "rolled_back", "candidate is no longer mountable"
        evidence_id = record(db, "rollback", merge_id, request, decision, reason,
                             {"volume": volume, "version": version})
    return report(db, "rollback", merge_id, decision, reason, evidence_id,
                  volume=volume, candidate_version=version)


def inspect(db: sqlite3.Connection, volume: str, version: str) -> dict:
    saved = row(db, "SELECT * FROM published_versions WHERE volume=? AND version=?",
                (volume, version))
    if saved:
        blocks = json.loads(saved["blocks_json"])
        valid = digest(blocks) == saved["content_digest"]
        decision = "mountable" if saved["state"] == "mountable" and valid else "unavailable"
        return {"volume": volume, "version": version, "decision": decision,
                "reason": "published checksum verified" if decision == "mountable"
                else "rolled back or checksum mismatch",
                "blocks": blocks if decision == "mountable" else None,
                "content_digest": saved["content_digest"]}
    base = row(db, "SELECT * FROM base_versions WHERE volume=? AND version=?",
               (volume, version))
    if base:
        blocks = json.loads(base["blocks_json"])
        return {"volume": volume, "version": version,
                "decision": "mountable" if base["state"] == "mountable" else "unavailable",
                "reason": "pre-existing base version retained",
                "blocks": blocks, "content_digest": digest(blocks)}
    return {"volume": volume, "version": version, "decision": "unavailable",
            "reason": "unknown version", "blocks": None, "content_digest": None}
