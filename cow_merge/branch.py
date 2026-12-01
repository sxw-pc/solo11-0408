"""Branch write-set registration and materialization."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any, Iterator

from .store import canonical, clean_blocks, digest, record, report, row, transaction


def require_mountable_base(db: sqlite3.Connection, volume: str, version: str) -> None:
    """Validate base mountability without decoding the block dictionary."""
    base = row(db, "SELECT state FROM base_versions WHERE volume=? AND version=?",
               (volume, version))
    if base:
        if base["state"] != "mountable":
            raise ValueError("base version is not mountable")
        return
    published = row(db, "SELECT state FROM published_versions"
                    " WHERE volume=? AND version=?", (volume, version))
    if published and published["state"] == "mountable":
        return
    raise ValueError("unknown or rolled-back base version")


def base_blocks(db: sqlite3.Connection, volume: str, version: str) -> dict[str, str]:
    require_mountable_base(db, volume, version)
    base = row(db, "SELECT blocks_json FROM base_versions WHERE volume=? AND version=?",
               (volume, version))
    if base:
        return json.loads(base["blocks_json"])
    published = row(db, "SELECT blocks_json FROM published_versions"
                    " WHERE volume=? AND version=?", (volume, version))
    return json.loads(published["blocks_json"])


def ensure_base_entries(db: sqlite3.Connection, volume: str, version: str,
                        blocks: dict[str, str] | None = None) -> None:
    """Index a base version's blocks for lazy bounded readers.

    Write paths pass the block dictionary they already hold; the decode
    fallback only runs for databases written before the index existed.
    Must be called inside a transaction.
    """
    found = db.execute("SELECT 1 FROM base_block_entries WHERE volume=? AND version=?"
                       " LIMIT 1", (volume, version)).fetchone()
    if found:
        return
    if blocks is None:
        blocks = base_blocks(db, volume, version)
    db.executemany(
        "INSERT OR IGNORE INTO base_block_entries(volume,version,block,value)"
        " VALUES (?,?,?,?)",
        [(volume, version, int(key), value) for key, value in blocks.items()])


def iter_events(db: sqlite3.Connection, volume: str, branch: str) -> Iterator[dict]:
    """Lazy cursor over the ordered event history; one row decoded at a time."""
    cursor = db.execute(
        "SELECT seq,event_id,block,value,op,request_digest FROM branch_events"
        " WHERE volume=? AND branch=? ORDER BY seq", (volume, branch))
    for item in cursor:
        yield dict(item)


def events(db: sqlite3.Connection, volume: str, branch: str) -> list[dict]:
    return list(iter_events(db, volume, branch))


def branch_snapshot(db: sqlite3.Connection, volume: str, branch: str) -> dict:
    head = row(db, "SELECT * FROM branch_heads WHERE volume=? AND branch=?", (volume, branch))
    if not head or head["state"] != "ready":
        raise ValueError(f"branch {branch} is not ready")
    # Decode the base exactly once: inherit always returns to the original
    # base value, never to a temporary materialized value, so replaying a
    # long history no longer re-decodes the base per inherit event.
    base = base_blocks(db, volume, head["base_version"])
    blocks = dict(base)
    all_events = events(db, volume, branch)
    for event in all_events:
        key = str(event["block"])
        if event["op"] == "write":
            blocks[key] = event["value"]
        elif event["op"] == "remove":
            blocks.pop(key, None)
        elif event["op"] == "inherit":
            if key in base:
                blocks[key] = base[key]
            else:
                blocks.pop(key, None)
    return {"head": head, "blocks": blocks, "events": all_events}


def _head_digest(db: sqlite3.Connection, volume: str, branch: str,
                 version: str) -> tuple[str, int]:
    """Stream the head digest over the event cursor.

    Byte-identical to ``digest({"base": version, "events": [...]})`` but the
    full event list is never materialized for long histories.
    """
    hasher = hashlib.sha256()
    hasher.update(b'{"base":')
    hasher.update(json.dumps(version, ensure_ascii=False).encode("utf-8"))
    hasher.update(b',"events":[')
    count = 0
    cursor = db.execute(
        "SELECT seq,block,op,value FROM branch_events"
        " WHERE volume=? AND branch=? ORDER BY seq", (volume, branch))
    for seq, block, op, value in cursor:
        if count:
            hasher.update(b",")
        hasher.update(json.dumps([seq, block, op, value], ensure_ascii=False,
                                 separators=(",", ":")).encode("utf-8"))
        count += 1
    hasher.update(b"]}")
    return hasher.hexdigest(), count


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
                ensure_base_entries(db, volume, version, blocks=base_input)
        elif base and json.loads(base["blocks_json"]) != base_input and "base_blocks" in request:
            decision, reason = "rejected", "base version content differs"
        elif published and published["state"] != "mountable":
            decision, reason = "rejected", "base version is rolled back"
        if base:
            ensure_base_entries(db, volume, version)
        elif published and published["state"] == "mountable":
            ensure_base_entries(db, volume, version)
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
            head_hash, event_count = _head_digest(db, volume, branch, version)
            db.execute("INSERT INTO branch_heads"
                       "(volume,branch,base_version,seq,head_digest,state)"
                       " VALUES (?,?,?,?,?,'ready')"
                       " ON CONFLICT(volume,branch) DO UPDATE SET"
                       " seq=excluded.seq,head_digest=excluded.head_digest,state='ready'",
                       (volume, branch, version, event_count, head_hash))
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
