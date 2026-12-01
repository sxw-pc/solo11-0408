"""SQLite state, transactions, and evidence primitives."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


def canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS base_versions (
  volume TEXT NOT NULL, version TEXT NOT NULL, blocks_json TEXT NOT NULL,
  parent_version TEXT, state TEXT NOT NULL DEFAULT 'mountable',
  PRIMARY KEY(volume, version)
);
CREATE TABLE IF NOT EXISTS branch_heads (
  volume TEXT NOT NULL, branch TEXT NOT NULL, base_version TEXT NOT NULL,
  seq INTEGER NOT NULL, head_digest TEXT NOT NULL, state TEXT NOT NULL,
  PRIMARY KEY(volume, branch)
);
CREATE TABLE IF NOT EXISTS branch_events (
  volume TEXT NOT NULL, branch TEXT NOT NULL, seq INTEGER NOT NULL,
  event_id TEXT NOT NULL, block INTEGER NOT NULL, value TEXT, op TEXT NOT NULL,
  request_digest TEXT NOT NULL,
  PRIMARY KEY(volume, branch, seq), UNIQUE(volume, branch, event_id)
);
CREATE TABLE IF NOT EXISTS merge_contracts (
  merge_id TEXT PRIMARY KEY, volume TEXT NOT NULL, left_branch TEXT NOT NULL,
  right_branch TEXT NOT NULL, base_version TEXT NOT NULL,
  left_digest TEXT NOT NULL, right_digest TEXT NOT NULL,
  mode TEXT NOT NULL, resolutions_json TEXT NOT NULL,
  state TEXT NOT NULL, result_digest TEXT, reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS conflict_cases (
  merge_id TEXT NOT NULL, block INTEGER NOT NULL,
  left_value TEXT, right_value TEXT, choice TEXT, evidence_digest TEXT,
  state TEXT NOT NULL, PRIMARY KEY(merge_id, block)
);
CREATE TABLE IF NOT EXISTS merge_transactions (
  merge_id TEXT PRIMARY KEY, volume TEXT NOT NULL, candidate_version TEXT NOT NULL,
  source_digest TEXT NOT NULL, result_digest TEXT NOT NULL,
  blocks_json TEXT NOT NULL, state TEXT NOT NULL, reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS published_versions (
  volume TEXT NOT NULL, version TEXT NOT NULL, merge_id TEXT NOT NULL UNIQUE,
  blocks_json TEXT NOT NULL, content_digest TEXT NOT NULL,
  state TEXT NOT NULL, PRIMARY KEY(volume, version)
);
CREATE TABLE IF NOT EXISTS evidence (
  id INTEGER PRIMARY KEY AUTOINCREMENT, action TEXT NOT NULL,
  object_id TEXT NOT NULL, input_digest TEXT NOT NULL,
  decision TEXT NOT NULL, reason TEXT NOT NULL, detail_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS replica_log (
  replica TEXT NOT NULL, seq INTEGER NOT NULL, message_id TEXT NOT NULL,
  kind TEXT NOT NULL, decision_id TEXT, logical_id TEXT,
  payload_digest TEXT NOT NULL, payload_json TEXT NOT NULL,
  outcome TEXT NOT NULL, detail_json TEXT NOT NULL,
  PRIMARY KEY(replica, seq), UNIQUE(replica, message_id)
);
CREATE TABLE IF NOT EXISTS replica_decisions (
  replica TEXT NOT NULL, decision_id TEXT NOT NULL, kind TEXT NOT NULL,
  logical_id TEXT NOT NULL, volume TEXT NOT NULL, version TEXT NOT NULL,
  merge_id TEXT NOT NULL, result_digest TEXT NOT NULL,
  payload_json TEXT NOT NULL, term INTEGER NOT NULL, state TEXT NOT NULL,
  quorum_json TEXT NOT NULL, reason TEXT NOT NULL,
  PRIMARY KEY(replica, decision_id)
);
CREATE INDEX IF NOT EXISTS replica_decisions_logical
  ON replica_decisions(replica, logical_id, kind, state);
CREATE TABLE IF NOT EXISTS replica_versions (
  replica TEXT NOT NULL, volume TEXT NOT NULL, version TEXT NOT NULL,
  merge_id TEXT NOT NULL, decision_id TEXT NOT NULL,
  blocks_json TEXT NOT NULL, content_digest TEXT NOT NULL,
  state TEXT NOT NULL, reason TEXT NOT NULL,
  PRIMARY KEY(replica, volume, version)
);
CREATE TABLE IF NOT EXISTS replica_mounts (
  replica TEXT NOT NULL, volume TEXT NOT NULL, version TEXT NOT NULL,
  content_digest TEXT NOT NULL, decision_id TEXT NOT NULL,
  PRIMARY KEY(replica, volume, version)
);
CREATE TABLE IF NOT EXISTS coordinator_decisions (
  decision_id TEXT PRIMARY KEY, logical_id TEXT NOT NULL, kind TEXT NOT NULL,
  volume TEXT NOT NULL, version TEXT NOT NULL, merge_id TEXT NOT NULL,
  result_digest TEXT NOT NULL, payload_json TEXT NOT NULL,
  state TEXT NOT NULL, term INTEGER NOT NULL,
  prepared_acks_json TEXT NOT NULL, committed_acks_json TEXT NOT NULL,
  reason TEXT NOT NULL
);
"""


def connect(path: str | Path) -> sqlite3.Connection:
    db = sqlite3.connect(str(path))
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    return db


@contextmanager
def transaction(db: sqlite3.Connection) -> Iterator[None]:
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.commit()
    except Exception:
        db.rollback()
        raise


def row(db: sqlite3.Connection, query: str, args: tuple = ()) -> dict | None:
    found = db.execute(query, args).fetchone()
    return dict(found) if found else None


def record(db: sqlite3.Connection, action: str, object_id: str,
           request: Any, decision: str, reason: str, detail: Any) -> int:
    cur = db.execute(
        "INSERT INTO evidence(action,object_id,input_digest,decision,reason,detail_json)"
        " VALUES (?,?,?,?,?,?)",
        (action, object_id, digest(request), decision, reason, canonical(detail)),
    )
    return int(cur.lastrowid)


def report(db: sqlite3.Connection, action: str, object_id: str,
           decision: str, reason: str, evidence_id: int, **fields: Any) -> dict:
    saved = row(db, "SELECT * FROM evidence WHERE id=?", (evidence_id,))
    if not saved:
        raise ValueError("evidence missing after commit")
    return {
        "action": action, "object_id": object_id, "decision": decision,
        "reason": reason, "evidence_id": evidence_id,
        "evidence_digest": saved["input_digest"], **fields,
    }


def evidence_for(db: sqlite3.Connection, action: str, object_id: str,
                 input_digest: str) -> dict | None:
    return row(db, "SELECT * FROM evidence WHERE action=? AND object_id=?"
               " AND input_digest=? ORDER BY id DESC LIMIT 1",
               (action, object_id, input_digest))


def clean_blocks(blocks: Any) -> dict[str, str]:
    if not isinstance(blocks, dict):
        raise ValueError("blocks must be an object")
    out: dict[str, str] = {}
    for key, value in blocks.items():
        idx = int(key)
        if idx < 0 or str(idx) != str(key) or not isinstance(value, str):
            raise ValueError("invalid block index or content")
        out[str(idx)] = value
    return out
