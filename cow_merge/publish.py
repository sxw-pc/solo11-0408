"""Candidate preparation, publish, rollback, and mountability decisions.

``publish``/``rollback``/``inspect`` are the single-store path.  The
``*_replicated`` functions bind the very same business decision to durable
replica commit evidence: a version becomes mountable only after a quorum of
independent replicas recorded the same commit decision and hold blocks that
recompute to it.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from .conflict import recompute
from .replication import (
    QUORUM,
    Coordinator,
    ReplicaGroup,
    _payload,
    decision_id_for,
    replica_view,
)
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


def _latest_decision(coordinator: sqlite3.Connection,
                     logical_id: str) -> dict | None:
    found = row(coordinator, "SELECT * FROM coordinator_decisions"
                " WHERE logical_id=? AND state!='aborted' ORDER BY rowid DESC LIMIT 1",
                (logical_id,))
    return dict(found) if found else None


def publish_replicated(group: ReplicaGroup, request: dict[str, Any], *,
                       coordinator: Coordinator | None = None,
                       recipients: list[str] | None = None) -> dict:
    """Prepare, commit over replicas, and record replica-bound evidence.

    ``recipients`` limits which replicas are notified after the commit record
    is durable, which models a coordinator that exits before reaching all of
    them.  The decision still belongs to the whole logical identity; it is
    only deliverable evidence that is partial.
    """
    db = group.replicas["r1"]
    merge_id = str(request["merge_id"])
    candidate_version = str(request["candidate_version"])
    pause = bool(request.get("pause_before_commit", False))
    contract = row(db, "SELECT * FROM merge_contracts WHERE merge_id=?", (merge_id,))
    if not contract:
        decision, reason = "blocked", "merge contract does not exist"
        volume, current = str(request.get("volume", "")), None
    else:
        volume = contract["volume"]
        current = recompute(db, merge_id)
        decision, reason = current["state"], current["reason"]
    logical_id = f"{volume}/{candidate_version}"
    intent = None
    committed = False
    coordinator = coordinator or Coordinator(group, term=group.term)
    with transaction(db):
        old = row(db, "SELECT * FROM merge_transactions WHERE merge_id=?", (merge_id,))
        version = row(db, "SELECT * FROM published_versions WHERE volume=? AND version=?",
                      (volume, candidate_version))
        existing = _latest_decision(group.coordinator, logical_id)
        if old and old["candidate_version"] != candidate_version:
            decision, reason = "rejected", "merge id already uses another candidate version"
        elif old and old["state"] == "rolled_back":
            decision, reason = "rejected", "rolled-back candidate cannot be republished"
        elif version and version["merge_id"] != merge_id:
            decision, reason = "rejected", "candidate version belongs to another merge"
        elif existing and existing["state"] == "committed":
            decision, reason = "published", "replica decision already committed"
            intent = _intent_from_coordinator(existing)
            committed = True
        elif old and old["state"] == "published":
            if existing and existing["result_digest"] != old["result_digest"]:
                decision, reason = "rejected", "logical publication has another decision"
            else:
                decision, reason = "published", "idempotent publish replay"
                intent = _adopt_intent(group, coordinator, volume, candidate_version,
                                       merge_id, old["source_digest"])
                committed = True
        elif current and current["state"] == "ready":
            if old and old["source_digest"] != current["source_digest"]:
                decision, reason = "stale", "source changed after candidate was prepared"
            elif pause:
                db.execute("INSERT INTO merge_transactions"
                           "(merge_id,volume,candidate_version,source_digest,result_digest,"
                           "blocks_json,state,reason) VALUES (?,?,?,?,?,?,'prepared',?)"
                           " ON CONFLICT(merge_id) DO UPDATE SET state='prepared',"
                           " reason=excluded.reason",
                           (merge_id, volume, candidate_version, current["source_digest"],
                            digest(current["blocks"]), canonical(current["blocks"]),
                            "candidate retained for resume"))
                intent = _intent_record(db, volume, candidate_version, merge_id,
                                        current["blocks"], "prepared",
                                        "replica prepare is pending",
                                        current["source_digest"])
                decision, reason = "prepared", "candidate retained for resume"
            elif not old or old["state"] in {"prepared", "blocked"}:
                result_digest = digest(current["blocks"])
                expected = decision_id_for(volume, candidate_version, merge_id,
                                           result_digest)
                if existing and existing["decision_id"] != expected:
                    decision, reason = ("rejected",
                                        "logical publication already has another decision")
                elif old and old["result_digest"] != result_digest:
                    decision, reason = "invalid", "candidate checksum changed before commit"
                else:
                    # The durable decision record lives in the coordinator store;
                    # it is written before any prepare leaves the coordinator.
                    intent = coordinator.intent(
                        volume, candidate_version, merge_id, current["blocks"],
                        source_digest=current["source_digest"])
                    committed = True
        else:
            decision = current["state"] if current else decision
            if current:
                reason = current["reason"]
        evidence_id = record(db, "publish", merge_id, request, decision, reason,
                             {"candidate_version": candidate_version,
                              "source_digest": current["source_digest"] if current else None,
                              "logical_id": logical_id,
                              "intent": _public_intent(intent)})
    if committed and intent is not None:
        # Prepare reaches every online replica; only the commit notification is
        # narrowed to ``recipients``.  That models a coordinator that exits
        # after notifying a subset but before all replicas observe the commit.
        coordinator.prepare(intent)
        group.deliver()
        result = coordinator.commit(intent, recipients=recipients)
        group.deliver()
        if result.get("decision") == "committed":
            holders = group.committed_holders(intent["decision_id"])
            if len(holders) < QUORUM:
                result["decision"] = "waiting"
                result["reason"] = ("commit record is durable but fewer than a"
                                    " quorum of replicas observed it")
        decision = "published" if result["decision"] == "committed" else "waiting"
        reason = ("candidate atomically published" if decision == "published"
                  else "commit record exists but prepare quorum is missing")
        if intent["state"] == "prepared" and decision != "published":
            intent["state"] = "waiting"
        with transaction(db):
            if decision == "published":
                result_digest = intent["result_digest"]
                db.execute("INSERT INTO merge_transactions"
                           "(merge_id,volume,candidate_version,source_digest,result_digest,"
                           "blocks_json,state,reason) VALUES (?,?,?,?,?,?,'published',?)"
                           " ON CONFLICT(merge_id) DO UPDATE SET state='published',"
                           " reason=excluded.reason,result_digest=excluded.result_digest",
                           (merge_id, volume, candidate_version,
                            current["source_digest"] if current else intent["source_digest"],
                            result_digest,
                            canonical(intent["blocks"]), "replica quorum commit"))
                db.execute("INSERT INTO published_versions"
                           "(volume,version,merge_id,blocks_json,content_digest,state)"
                           " VALUES (?,?,?,?,?,'mountable')"
                           " ON CONFLICT(volume,version) DO UPDATE SET"
                           " blocks_json=excluded.blocks_json,"
                           " content_digest=excluded.content_digest,state='mountable'",
                           (volume, candidate_version, merge_id,
                            canonical(intent["blocks"]), result_digest))
            evidence_id = record(db, "publish", merge_id, request, decision, reason,
                                 {"candidate_version": candidate_version,
                                  "source_digest": current["source_digest"] if current
                                  else intent["source_digest"],
                                  "logical_id": logical_id,
                                  "intent": _public_intent(intent),
                                  "prepared_acks": result.get("prepared_acks"),
                                  "notified": result.get("notified"),
                                  "decision_id": intent["decision_id"]})
        published_intent = intent
    else:
        published_intent = intent
    saved = row(db, "SELECT state,result_digest FROM merge_transactions WHERE merge_id=?",
                (merge_id,))
    ack_result = locals().get("result")
    return report(db, "publish", merge_id, decision, reason, evidence_id,
                  volume=volume, candidate_version=candidate_version,
                  transaction_state=saved["state"] if saved else None,
                  result_digest=saved["result_digest"] if saved else None,
                  logical_id=logical_id,
                  decision_id=published_intent["decision_id"]
                  if published_intent else None,
                  prepared_acks=(ack_result.get("prepared_acks")
                                 if committed and intent and ack_result else None),
                  notified=(ack_result.get("notified")
                            if committed and intent and ack_result else None))


def _intent_from_coordinator(decision: dict) -> dict:
    payload = json.loads(decision["payload_json"])
    return {"decision_id": decision["decision_id"],
            "logical_id": decision["logical_id"],
            "volume": decision["volume"], "version": decision["version"],
            "merge_id": decision["merge_id"], "blocks": payload["blocks"],
            "payload": payload, "result_digest": decision["result_digest"],
            "source_digest": "", "state": decision["state"],
            "reason": "adopted durable coordinator decision"}


def _adopt_intent(group: ReplicaGroup, coordinator: Coordinator, volume: str,
                  version: str, merge_id: str, source_digest: str) -> dict:
    """Rebuild the intent from durable evidence without recomputing sources."""
    existing = _latest_decision(group.coordinator, f"{volume}/{version}")
    if existing:
        return _intent_from_coordinator(existing)
    for name in group.available():
        found = row(group.replicas[name], "SELECT payload_json FROM replica_decisions"
                    " WHERE replica=? AND logical_id=? AND kind='commit'"
                    " ORDER BY rowid DESC LIMIT 1", (name, f"{volume}/{version}"))
        if found:
            payload = json.loads(found["payload_json"])
            return {"decision_id": decision_id_for(volume, version, merge_id,
                                                   payload["content_digest"]),
                    "logical_id": f"{volume}/{version}", "volume": volume,
                    "version": version, "merge_id": merge_id,
                    "blocks": payload["blocks"], "payload": payload,
                    "result_digest": payload["content_digest"],
                    "source_digest": source_digest, "state": "prepared",
                    "reason": "intent adopted from replica commit evidence"}
    raise ValueError("no durable evidence for the published version")


def _intent_record(db: sqlite3.Connection, volume: str, version: str,
                   merge_id: str, blocks: dict[str, str], state: str,
                   reason: str, source_digest: str = "") -> dict:
    payload = _payload(volume, version, merge_id, blocks)
    return {"decision_id": decision_id_for(volume, version, merge_id,
                                           payload["content_digest"]),
            "logical_id": f"{volume}/{version}", "volume": volume,
            "version": version, "merge_id": merge_id, "payload": payload,
            "blocks": blocks, "result_digest": payload["content_digest"],
            "source_digest": source_digest, "state": state, "reason": reason}


def _public_intent(intent: dict | None) -> dict | None:
    if intent is None:
        return None
    return {key: value for key, value in intent.items() if key != "blocks"}


def mount_replicated(group: ReplicaGroup, request: dict[str, Any], *,
                     coordinator: Coordinator | None = None) -> dict:
    volume = str(request["volume"])
    version = str(request["version"])
    logical_id = f"{volume}/{version}"
    coordinator = coordinator or Coordinator(group, term=group.term)
    decision = _latest_decision(group.coordinator, logical_id)
    if not decision or decision["state"] != "committed":
        return {"decision": "unavailable", "logical_id": logical_id,
                "reason": "no durable commit decision for this version"}
    fresh = row(group.coordinator, "SELECT committed_acks_json FROM"
                " coordinator_decisions WHERE decision_id=?",
                (decision["decision_id"],))
    group.confirm_decision(decision["decision_id"],
                           json.loads(fresh["committed_acks_json"]))
    coordinator.mount({"decision_id": decision["decision_id"],
                       "logical_id": logical_id})
    group.deliver()
    views = {name: replica_view(group, name, volume, version)
             for name in group.available()}
    mountable = [name for name, view in views.items()
                 if view["decision"] == "mountable"
                 and view["decision_id"] == decision["decision_id"]]
    if len(mountable) < QUORUM:
        return {"decision": "unavailable", "logical_id": logical_id,
                "decision_id": decision["decision_id"],
                "reason": "fewer than a quorum of replicas hold mountable content",
                "replicas": views}
    return {"decision": "mountable", "logical_id": logical_id,
            "decision_id": decision["decision_id"],
            "content_digest": decision["result_digest"],
            "reason": "replica commit evidence and blocks verified",
            "mountable_replicas": sorted(mountable), "replicas": views}


def inspect_replicated(group: ReplicaGroup, replica: str, volume: str,
                       version: str) -> dict:
    return replica_view(group, replica, volume, version)


def rollback_replicated(group: ReplicaGroup, request: dict[str, Any], *,
                        coordinator: Coordinator | None = None) -> dict:
    logical_id = str(request["logical_id"]) if "logical_id" in request else (
        f"{request['volume']}/{request['version']}")
    decision = _latest_decision(group.coordinator, logical_id)
    if not decision:
        return {"decision": "rejected", "logical_id": logical_id,
                "reason": "no committed decision to roll back"}
    if decision["state"] != "committed":
        return {"decision": "rejected", "logical_id": logical_id,
                "reason": "decision is not committed"}
    coordinator = coordinator or Coordinator(group, term=1)
    result = coordinator.rollback(decision["decision_id"])
    group.deliver()
    return {**result, "logical_id": logical_id, "decision": "rolled_back",
            "reason": "decision is no longer mountable",
            "decision_id": decision["decision_id"]}
