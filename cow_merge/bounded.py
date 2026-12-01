"""Bounded working-set merge evaluation over persistent segment state.

Scheme: persistent ordered segment state, updated incrementally per event.
Each branch head pins a segment run; the run reduces the ordered event
history to one row per touched block (the last event wins, so ``inherit``
always resolves against the *base* value at read time, never against a
temporary materialized value).  A merge scan then streams base, left and
right block readers through the same decision core as the classic per-event
implementation and writes confirmed output segments atomically.

Guarantees this module is built around:

* Working-set counting covers active decoded blocks, operation contexts and
  staging state; persistent output is written incrementally.
* A block's output segment is only confirmed inside the single scan
  transaction, after every source stream has been fully covered — a later
  same-block event or a source change can never rewrite confirmed output
  (segments are keyed by ``source_digest``).
* Publishing requires a complete coverage proof (``merge_runs`` row in
  state ``complete`` for the *current* source digest); an unread tail
  cannot pretend there are no conflicts, and a new contract can never
  reuse the old source's coverage proof.
* Interrupting the build or the scan and resuming later cannot splice
  confirmed segments of one source with the tail of another: runs are
  keyed by the exact source head digest, and the scan is atomic.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any, Iterator

from .branch import ensure_base_entries, require_mountable_base
from .conflict import _decision_for, _persist_contract, decide_streams
from .store import digest, record, report, row, transaction
from .streams import WorkingSet, drain, lease_stream

SEGMENT_BATCH = 256


def pin_source(db: sqlite3.Connection, volume: str, left: str,
               right: str) -> dict:
    """Pin both branch heads and the shared base without decoding blocks."""
    lhs = row(db, "SELECT * FROM branch_heads WHERE volume=? AND branch=?", (volume, left))
    rhs = row(db, "SELECT * FROM branch_heads WHERE volume=? AND branch=?", (volume, right))
    if not lhs or lhs["state"] != "ready":
        raise ValueError(f"branch {left} is not ready")
    if not rhs or rhs["state"] != "ready":
        raise ValueError(f"branch {right} is not ready")
    if lhs["base_version"] != rhs["base_version"]:
        raise ValueError("branches have different base versions")
    require_mountable_base(db, volume, lhs["base_version"])
    return {
        "base_version": lhs["base_version"],
        "left_head": lhs["head_digest"],
        "right_head": rhs["head_digest"],
        "left_seq": lhs["seq"],
        "right_seq": rhs["seq"],
        "source_digest": digest({
            "base": lhs["base_version"],
            "left": lhs["head_digest"],
            "right": rhs["head_digest"],
        }),
    }


def ensure_segment_run(db: sqlite3.Connection, volume: str, branch: str,
                       ws: WorkingSet | None = None,
                       batch_size: int = SEGMENT_BATCH) -> dict:
    """Build or resume the persistent segment run pinned to the current head.

    Events are applied in ``seq`` order; ``events_done`` advances in the same
    transaction as each batch, so an interrupted run resumes exactly where it
    committed.  If the branch advanced while interrupted, the new head digest
    selects a different run id and the stale partial run is never consulted.
    """
    ws = ws if ws is not None else WorkingSet()
    head = row(db, "SELECT * FROM branch_heads WHERE volume=? AND branch=?", (volume, branch))
    if not head or head["state"] != "ready":
        raise ValueError(f"branch {branch} is not ready")
    run_id = digest({"volume": volume, "branch": branch, "head": head["head_digest"]})
    run = row(db, "SELECT * FROM segment_runs WHERE run_id=?", (run_id,))
    if run and run["state"] == "complete":
        return run
    done = run["events_done"] if run else 0
    if run is None:
        with transaction(db):
            db.execute("INSERT INTO segment_runs"
                       "(run_id,volume,branch,base_version,head_digest,events_total,"
                       "events_done,state) VALUES (?,?,?,?,?,?,?,'building')",
                       (run_id, volume, branch, head["base_version"],
                        head["head_digest"], head["seq"], 0))
    while done < head["seq"]:
        with transaction(db):
            cursor = db.execute(
                "SELECT seq,block,op,value FROM branch_events"
                " WHERE volume=? AND branch=? AND seq>? ORDER BY seq", (volume, branch, done))
            applied = 0
            for seq, block, op, value in cursor:
                with ws.op():
                    with ws.block():
                        db.execute(
                            "INSERT INTO segment_states(run_id,block,seq,op,value)"
                            " VALUES (?,?,?,?,?)"
                            " ON CONFLICT(run_id,block) DO UPDATE SET"
                            " seq=excluded.seq,op=excluded.op,value=excluded.value"
                            " WHERE segment_states.seq < excluded.seq",
                            (run_id, block, seq, op, value))
                done = seq
                applied += 1
                if applied >= batch_size:
                    break
            if applied == 0:
                raise RuntimeError("branch events missing for pinned head")
            state = "complete" if done >= head["seq"] else "building"
            db.execute("UPDATE segment_runs SET events_done=?, state=? WHERE run_id=?",
                       (done, state, run_id))
    return row(db, "SELECT * FROM segment_runs WHERE run_id=?", (run_id,))


def _base_items(db: sqlite3.Connection, volume: str, version: str) -> Iterator:
    cursor = db.execute(
        "SELECT block, value FROM base_block_entries"
        " WHERE volume=? AND version=? ORDER BY block", (volume, version))
    for block, value in cursor:
        yield str(block), value


def base_block_stream(db: sqlite3.Connection, volume: str, version: str,
                      ws: WorkingSet | None = None):
    """Lazy ordered reader over a base version's blocks (no full decode)."""
    ws = ws if ws is not None else WorkingSet()
    with transaction(db):
        ensure_base_entries(db, volume, version)
    return lease_stream(ws, _base_items(db, volume, version))


def _branch_items(db: sqlite3.Connection, volume: str, branch: str,
                  ws: WorkingSet, run: dict | None = None) -> Iterator:
    """Resolve a branch's final blocks lazily: segment state overlaid on base.

    ``inherit`` resolves against the base entry aligned at the same key, so a
    temporary value written by an earlier event can never leak into the final
    view once a later event resets the block.  Callers must have indexed the
    base entries already (see ``ensure_base_entries``).
    """
    if run is None:
        run = ensure_segment_run(db, volume, branch, ws)
    states = lease_stream(ws, (
        (str(block), (op, value)) for block, op, value in db.execute(
            "SELECT block, op, value FROM segment_states WHERE run_id=? ORDER BY block",
            (run["run_id"],))))
    base = lease_stream(ws, _base_items(db, volume, run["base_version"]))
    state_head, base_head = states.next(), base.next()
    while state_head is not None or base_head is not None:
        state_key = int(state_head.key) if state_head is not None else None
        base_key = int(base_head.key) if base_head is not None else None
        if base_key is None or (state_key is not None and state_key < base_key):
            op, value = state_head.value
            emit = (state_head.key, value) if op == "write" else None
            state_head.release()
            state_head = None
            if emit is not None:
                yield emit
            state_head = states.next()
        elif state_key is None or base_key < state_key:
            emit = (base_head.key, base_head.value)
            base_head.release()
            base_head = None
            yield emit
            base_head = base.next()
        else:
            op, value = state_head.value
            if op == "write":
                emit = (state_head.key, value)
            elif op == "inherit":
                emit = (state_head.key, base_head.value)
            else:
                emit = None
            state_head.release()
            base_head.release()
            state_head = base_head = None
            if emit is not None:
                yield emit
            state_head, base_head = states.next(), base.next()


def branch_block_stream(db: sqlite3.Connection, volume: str, branch: str,
                        ws: WorkingSet | None = None):
    """Public lazy reader of a branch's final blocks in numeric block order."""
    ws = ws if ws is not None else WorkingSet()
    run = ensure_segment_run(db, volume, branch, ws)
    with transaction(db):
        ensure_base_entries(db, volume, run["base_version"])
    return lease_stream(ws, _branch_items(db, volume, branch, ws, run))


class _SegmentSink:
    """Streams confirmed output segments and conflict cases to SQLite."""

    def __init__(self, db: sqlite3.Connection, merge_id: str, source_digest: str):
        self.db = db
        self.merge_id = merge_id
        self.source_digest = source_digest
        self.outputs = 0
        self.cases = 0
        self.unresolved = 0

    def output(self, key: str, value: str) -> None:
        self.db.execute(
            "INSERT INTO merge_segments(merge_id,source_digest,block,value) VALUES (?,?,?,?)",
            (self.merge_id, self.source_digest, key, value))
        self.outputs += 1

    def case(self, case: dict) -> None:
        self.db.execute(
            "INSERT INTO conflict_cases"
            "(merge_id,block,left_value,right_value,choice,evidence_digest,state)"
            " VALUES (?,?,?,?,?,?,?)",
            (self.merge_id, case["block"], case["left"], case["right"],
             case["choice"], case["evidence_digest"], case["state"]))
        self.cases += 1
        if case["state"] == "unresolved":
            self.unresolved += 1


def _segment_items(db: sqlite3.Connection, merge_id: str, source_digest: str) -> Iterator:
    """Confirmed output segments in canonical (string-key) order."""
    cursor = db.execute(
        "SELECT block, value FROM merge_segments"
        " WHERE merge_id=? AND source_digest=? ORDER BY block", (merge_id, source_digest))
    for block, value in cursor:
        yield str(block), value


def _blocks_json_and_digest(items: Iterator) -> tuple[str, str]:
    """Stream canonical blocks JSON and its digest in a single pass.

    Byte-identical to ``canonical(blocks)``/``digest(blocks)`` of the full
    dictionary, computed without materializing it.
    """
    hasher = hashlib.sha256()
    parts: list[str] = []

    def emit(chunk: str) -> None:
        parts.append(chunk)
        hasher.update(chunk.encode("utf-8"))

    emit("{")
    first = True
    for key, value in items:
        if not first:
            emit(",")
        emit(json.dumps(str(key), ensure_ascii=False))
        emit(":")
        emit(json.dumps(value, ensure_ascii=False))
        first = False
    emit("}")
    return "".join(parts), hasher.hexdigest()


def _segments_json_and_digest(db: sqlite3.Connection, merge_id: str,
                              source_digest: str, ws: WorkingSet) -> tuple[str, str]:
    stream = lease_stream(ws, _segment_items(db, merge_id, source_digest))
    return _blocks_json_and_digest(drain(stream))


def _read_cases(db: sqlite3.Connection, merge_id: str) -> list[dict]:
    return [
        {"block": case["block"], "left": case["left_value"], "right": case["right_value"],
         "choice": case["choice"], "evidence_digest": case["evidence_digest"],
         "state": case["state"]}
        for case in db.execute(
            "SELECT block,left_value,right_value,choice,evidence_digest,state"
            " FROM conflict_cases WHERE merge_id=? ORDER BY block", (merge_id,))
    ]


def bounded_arbitrate(db: sqlite3.Connection, request: dict[str, Any],
                      ws: WorkingSet | None = None) -> dict:
    """Bounded counterpart of ``arbitrate``: same decisions, lazy evaluation."""
    ws = ws if ws is not None else WorkingSet()
    merge_id = str(request["merge_id"])
    volume = str(request["volume"])
    left = str(request["left_branch"])
    right = str(request["right_branch"])
    mode = str(request.get("mode", "auto"))
    resolutions = request.get("resolutions", {})
    if mode not in {"auto", "manual"} or not isinstance(resolutions, dict) or left == right:
        raise ValueError("invalid merge contract")
    if mode == "auto":
        resolutions = {}
    contract = {"merge_id": merge_id, "volume": volume, "left": left, "right": right,
                "mode": mode, "resolutions": resolutions, "state": "blocked",
                "reason": "", "source_digest": "", "base_version": "",
                "result_digest": None}
    pinned = None
    try:
        with ws.op():
            pinned = pin_source(db, volume, left, right)
        contract["source_digest"] = pinned["source_digest"]
        contract["base_version"] = pinned["base_version"]
    except ValueError as error:
        contract["reason"] = str(error)
    # Cheap guard first: a rejected or stale attempt must not rebuild runs or
    # touch confirmed output; the guards do not depend on the scan outcome.
    previous = row(db, "SELECT * FROM merge_contracts WHERE merge_id=?", (merge_id,))
    probe = contract if pinned is None else {**contract, "state": "ready", "reason": ""}
    pre_decision, _ = _decision_for(previous, probe)
    if pinned is not None and pre_decision not in {"rejected", "stale"}:
        left_run = ensure_segment_run(db, volume, left, ws)
        right_run = ensure_segment_run(db, volume, right, ws)
    with transaction(db):
        # Authoritative guard re-checked inside the write transaction.
        previous = row(db, "SELECT * FROM merge_contracts WHERE merge_id=?", (merge_id,))
        decision, reason = _decision_for(previous, probe)
        if decision not in {"rejected", "stale"}:
            if pinned is None:
                _persist_contract(db, contract)
                decision, reason = contract["state"], contract["reason"]
            else:
                ensure_base_entries(db, volume, pinned["base_version"])
                db.execute("DELETE FROM merge_segments WHERE merge_id=? AND source_digest=?",
                           (merge_id, pinned["source_digest"]))
                db.execute("DELETE FROM conflict_cases WHERE merge_id=?", (merge_id,))
                sink = _SegmentSink(db, merge_id, pinned["source_digest"])
                scanned = decide_streams(
                    _base_items(db, volume, pinned["base_version"]),
                    _branch_items(db, volume, left, ws, left_run),
                    _branch_items(db, volume, right, ws, right_run),
                    resolutions, sink, ws)
                unresolved = sink.unresolved
                contract["state"] = "blocked" if unresolved else "ready"
                contract["reason"] = ("different writes need a bound manual decision"
                                      if unresolved else "merge contract is satisfiable")
                _, result_digest = _segments_json_and_digest(
                    db, merge_id, pinned["source_digest"], ws)
                contract["result_digest"] = result_digest if not unresolved else None
                _persist_contract(db, contract)
                db.execute("INSERT INTO merge_runs"
                           "(merge_id,source_digest,left_run,right_run,base_version,"
                           "blocks_scanned,conflicts,result_digest,state)"
                           " VALUES (?,?,?,?,?,?,?,?,?)"
                           " ON CONFLICT(merge_id,source_digest) DO UPDATE SET"
                           " left_run=excluded.left_run,right_run=excluded.right_run,"
                           " base_version=excluded.base_version,"
                           " blocks_scanned=excluded.blocks_scanned,"
                           " conflicts=excluded.conflicts,"
                           " result_digest=excluded.result_digest,state=excluded.state",
                           (merge_id, pinned["source_digest"], left_run["run_id"],
                            right_run["run_id"], pinned["base_version"], scanned,
                            sink.cases, result_digest, "complete"))
                decision, reason = contract["state"], contract["reason"]
        evidence_id = record(db, "bounded-merge", merge_id, request, decision, reason,
                             {"source_digest": contract["source_digest"],
                              "cases": _read_cases(db, merge_id)})
    cases = _read_cases(db, merge_id)
    return report(db, "bounded-merge", merge_id, decision, reason, evidence_id,
                  volume=volume, base_version=contract["base_version"],
                  source_digest=contract["source_digest"],
                  result_digest=contract["result_digest"] if decision == "ready" else None,
                  cases=cases)


def bounded_recompute(db: sqlite3.Connection, merge_id: str,
                      ws: WorkingSet | None = None) -> dict:
    """Recheck a bounded contract against its pinned source and coverage."""
    ws = ws if ws is not None else WorkingSet()
    saved = row(db, "SELECT * FROM merge_contracts WHERE merge_id=?", (merge_id,))
    if not saved:
        raise ValueError("unknown merge contract")
    current = {"merge_id": merge_id, "volume": saved["volume"],
               "base_version": saved["base_version"],
               "source_digest": "", "result_digest": saved["result_digest"],
               "state": saved["state"], "reason": saved["reason"]}
    try:
        with ws.op():
            pinned = pin_source(db, saved["volume"], saved["left_branch"],
                                saved["right_branch"])
        current["source_digest"] = pinned["source_digest"]
    except ValueError:
        pinned = None
    if pinned is None or current["source_digest"] != saved["left_digest"]:
        current["state"], current["reason"] = "stale", "source branch changed"
    elif saved["state"] == "ready":
        run = row(db, "SELECT * FROM merge_runs WHERE merge_id=? AND source_digest=?",
                  (merge_id, saved["left_digest"]))
        if not run or run["state"] != "complete":
            current["state"], current["reason"] = "invalid", "source coverage proof is incomplete"
        else:
            _, redigest = _segments_json_and_digest(db, merge_id, saved["left_digest"], ws)
            if redigest != saved["result_digest"]:
                current["state"], current["reason"] = "invalid", "stored result digest does not recompute"
            else:
                current["state"], current["reason"] = "ready", "merge contract is satisfiable"
    return current


def bounded_publish(db: sqlite3.Connection, request: dict[str, Any],
                    ws: WorkingSet | None = None) -> dict:
    """Publish a bounded contract from its confirmed persistent segments."""
    ws = ws if ws is not None else WorkingSet()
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
        current = bounded_recompute(db, merge_id, ws)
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
            else:
                # Stream the confirmed segments of the pinned source only;
                # the digest was already proven against the contract above.
                blocks_json, result_digest = _segments_json_and_digest(
                    db, merge_id, current["source_digest"], ws)
                if pause:
                    db.execute("INSERT INTO merge_transactions"
                               "(merge_id,volume,candidate_version,source_digest,result_digest,"
                               "blocks_json,state,reason) VALUES (?,?,?,?,?,?,'prepared',?)"
                               " ON CONFLICT(merge_id) DO UPDATE SET state='prepared',reason=excluded.reason",
                               (merge_id, volume, candidate_version, current["source_digest"],
                                result_digest, blocks_json, "candidate retained for resume"))
                    decision, reason = "prepared", "candidate retained for resume"
                elif not old or old["state"] in {"prepared", "blocked"}:
                    if old and old["result_digest"] != result_digest:
                        decision, reason = "invalid", "candidate checksum changed before commit"
                    else:
                        db.execute("INSERT INTO merge_transactions"
                                   "(merge_id,volume,candidate_version,source_digest,result_digest,"
                                   "blocks_json,state,reason) VALUES (?,?,?,?,?,?,'published',?)"
                                   " ON CONFLICT(merge_id) DO UPDATE SET state='published',reason=excluded.reason",
                                   (merge_id, volume, candidate_version, current["source_digest"],
                                    result_digest, blocks_json, "atomic publish"))
                        db.execute("INSERT INTO published_versions"
                                   "(volume,version,merge_id,blocks_json,content_digest,state)"
                                   " VALUES (?,?,?,?,?,'mountable')"
                                   " ON CONFLICT(volume,version) DO UPDATE SET"
                                   " blocks_json=excluded.blocks_json,content_digest=excluded.content_digest,"
                                   " state='mountable'",
                                   (volume, candidate_version, merge_id, blocks_json, result_digest))
                        _index_published_segments(db, volume, candidate_version,
                                                  merge_id, current["source_digest"], ws)
                        decision, reason = "published", "candidate atomically published"
        else:
            decision = current["state"] if current else decision
            if current:
                reason = current["reason"]
        evidence_id = record(db, "bounded-publish", merge_id, request, decision, reason,
                             {"candidate_version": candidate_version,
                              "source_digest": current["source_digest"] if current else None})
    saved = row(db, "SELECT state,result_digest FROM merge_transactions WHERE merge_id=?", (merge_id,))
    return report(db, "bounded-publish", merge_id, decision, reason, evidence_id,
                  volume=volume, candidate_version=candidate_version,
                  transaction_state=saved["state"] if saved else None,
                  result_digest=saved["result_digest"] if saved else None)


def _index_published_segments(db: sqlite3.Connection, volume: str, version: str,
                              merge_id: str, source_digest: str,
                              ws: WorkingSet) -> None:
    """Index the freshly published version's blocks for lazy base readers."""
    stream = lease_stream(ws, _segment_items(db, merge_id, source_digest))
    for key, value in drain(stream):
        db.execute("INSERT OR IGNORE INTO base_block_entries(volume,version,block,value)"
                   " VALUES (?,?,?,?)", (volume, version, int(key), value))
