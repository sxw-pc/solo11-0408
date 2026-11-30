"""Branch write-set registration and materialization."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from .store import canonical, clean_blocks, digest, record, report, row, transaction


def base_blocks(db: sqlite3.Connection, volume: str, version: str) -> dict[str, str]:
    base = row(db, "SELECT blocks_json,state FROM base_versions WHERE volume=? AND version=?",
               (volume, version))
    if base:
        if base["state"] != "mountable":
            raise ValueError("base version is not mountable")
        return json.loads(base["blocks_json"])
    published = row(db, "SELECT blocks_json,state FROM published_versions"
                    " WHERE volume=? AND version=?", (volume, version))
    if published and published["state"] == "mountable":
        return json.loads(published["blocks_json"])
    raise ValueError("unknown or rolled-back base version")


def events(db: sqlite3.Connection, volume: str, branch: str) -> list[dict]:
    return [dict(item) for item in db.execute(
        "SELECT seq,event_id,block,value,op,request_digest FROM branch_events"
        " WHERE volume=? AND branch=? ORDER BY seq", (volume, branch))]


def branch_snapshot(db: sqlite3.Connection, volume: str, branch: str) -> dict:
    head = row(db, "SELECT * FROM branch_heads WHERE volume=? AND branch=?", (volume, branch))
    if not head or head["state"] != "ready":
        raise ValueError(f"branch {branch} is not ready")
    blocks = base_blocks(db, volume, head["base_version"])
    for event in events(db, volume, branch):
        key = str(event["block"])
        if event["op"] == "write":
            blocks[key] = event["value"]
        elif event["op"] == "remove":
            blocks.pop(key, None)
        elif event["op"] == "inherit":
            blocks = dict(blocks)
            base = base_blocks(db, volume, head["base_version"])
            if key in base:
                blocks[key] = base[key]
            else:
                blocks.pop(key, None)
    return {"head": head, "blocks": blocks, "events": events(db, volume, branch)}


def register(db: sqlite3.Connection, request: dict[str, Any]) -> dict:
    volume = str(request["volume"])
    branch = str(request["branch"])
    version = str(request["base_version"])
    object_id = f"{volume}/{branch}"
    request_hash = digest(request)
    base_input = clean_blocks(request.get("base_blocks", {}))
    writes = request.get("writes", [])
    if not isinstance(writes, list) or not writes:
        raise ValueError("writes must be a nonempty list")
    decision, reason = "accepted", "branch write set recorded"
    with transaction(db):
        base = row(db, "SELECT * FROM base_versions WHERE volume=? AND version=?",
                   (volume, version))
        published = row(db, "SELECT * FROM published_versions WHERE volume=? AND version=?",
                        (volume, version))
        if not base and not published:
            if "base_blocks" not in request:
                decision, reason = "rejected", "unknown base needs explicit block evidence"
            else:
                db.execute("INSERT INTO base_versions(volume,version,blocks_json) VALUES (?,?,?)",
                           (volume, version, canonical(base_input)))
        elif base and json.loads(base["blocks_json"]) != base_input and "base_blocks" in request:
            decision, reason = "rejected", "base version content differs"
        elif published and published["state"] != "mountable":
            decision, reason = "rejected", "base version is rolled back"
        head = row(db, "SELECT * FROM branch_heads WHERE volume=? AND branch=?",
                   (volume, branch))
        if head and head["base_version"] != version:
            decision, reason = "rejected", "branch base version changed"
        current_seq = head["seq"] if head else 0
        prepared: list[tuple] = []
        prepared_ids: set[str] = set()
        for item in writes:
            seq = int(item["seq"])
            block = int(item["block"])
            op = str(item.get("op", "write"))
            value = item.get("value")
            event_id = str(item["event_id"])
            if block < 0 or seq < 1 or op not in {"write", "remove", "inherit"}:
                decision, reason = "rejected", "invalid write index or operation"
                break
            if op == "write" and not isinstance(value, str):
                decision, reason = "rejected", "write requires a string value"
                break
            if op != "write":
                value = None
            item_hash = digest({"seq": seq, "block": block, "op": op, "value": value})
            old = row(db, "SELECT * FROM branch_events WHERE volume=? AND branch=?"
                      " AND event_id=?", (volume, branch, event_id))
            if old:
                if old["request_digest"] != item_hash:
                    decision, reason = "rejected", "event id reused with different content"
                    break
                continue
            if event_id in prepared_ids:
                decision, reason = "rejected", "duplicate event id within request"
                break
            seq_old = row(db, "SELECT * FROM branch_events WHERE volume=? AND branch=?"
                          " AND seq=?", (volume, branch, seq))
            if seq_old or seq != current_seq + len(prepared) + 1:
                decision, reason = "rejected", "branch sequence has gap or conflict"
                break
            prepared.append((volume, branch, seq, event_id, block, value, op, item_hash))
            prepared_ids.add(event_id)
        if decision == "accepted":
            for entry in prepared:
                db.execute("INSERT INTO branch_events"
                           "(volume,branch,seq,event_id,block,value,op,request_digest)"
                           " VALUES (?,?,?,?,?,?,?,?)", entry)
            all_events = events(db, volume, branch)
            head_hash = digest({"base": version, "events": [
                (e["seq"], e["block"], e["op"], e["value"]) for e in all_events]})
            db.execute("INSERT INTO branch_heads"
                       "(volume,branch,base_version,seq,head_digest,state)"
                       " VALUES (?,?,?,?,?,'ready')"
                       " ON CONFLICT(volume,branch) DO UPDATE SET"
                       " seq=excluded.seq,head_digest=excluded.head_digest,state='ready'",
                       (volume, branch, version, len(all_events), head_hash))
        evidence_id = record(db, "branch", object_id, request, decision, reason,
                             {"base_version": version, "events_added": len(prepared)
                              if decision == "accepted" else 0})
    return report(db, "branch", object_id, decision, reason, evidence_id,
                  volume=volume, branch=branch, base_version=version,
                  head_digest=row(db, "SELECT head_digest FROM branch_heads"
                                  " WHERE volume=? AND branch=?", (volume, branch))["head_digest"]
                  if row(db, "SELECT head_digest FROM branch_heads"
                         " WHERE volume=? AND branch=?", (volume, branch)) else None,
                  input_digest=request_hash)
