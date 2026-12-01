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
CREATE TABLE IF NOT EXISTS base_block_entries (
  volume TEXT NOT NULL, version TEXT NOT NULL, block INTEGER NOT NULL,
  value TEXT NOT NULL, PRIMARY KEY(volume, version, block)
);
CREATE TABLE IF NOT EXISTS segment_runs (
  run_id TEXT PRIMARY KEY, volume TEXT NOT NULL, branch TEXT NOT NULL,
  base_version TEXT NOT NULL, head_digest TEXT NOT NULL,
  events_total INTEGER NOT NULL, events_done INTEGER NOT NULL,
  state TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS segment_states (
  run_id TEXT NOT NULL, block INTEGER NOT NULL, seq INTEGER NOT NULL,
  op TEXT NOT NULL, value TEXT, PRIMARY KEY(run_id, block)
);
CREATE TABLE IF NOT EXISTS merge_runs (
  merge_id TEXT NOT NULL, source_digest TEXT NOT NULL,
  left_run TEXT NOT NULL, right_run TEXT NOT NULL,
  base_version TEXT NOT NULL, blocks_scanned INTEGER NOT NULL,
  conflicts INTEGER NOT NULL, result_digest TEXT, state TEXT NOT NULL,
  PRIMARY KEY(merge_id, source_digest)
);
CREATE TABLE IF NOT EXISTS merge_segments (
  merge_id TEXT NOT NULL, source_digest TEXT NOT NULL, block TEXT NOT NULL,
  value TEXT NOT NULL, PRIMARY KEY(merge_id, source_digest, block)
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
