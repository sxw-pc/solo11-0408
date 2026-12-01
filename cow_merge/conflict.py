"""Merge contract arbitration over two materialized branches."""

from __future__ import annotations

import json
import sqlite3
from contextlib import nullcontext
from typing import Any, Iterable, Protocol

from .branch import base_blocks, branch_snapshot
from .store import canonical, digest, record, report, row, transaction
from .streams import WorkingSet, lease_stream


def source_state(db: sqlite3.Connection, volume: str, left: str,
                 right: str) -> tuple[dict, dict, dict, str]:
    lhs = branch_snapshot(db, volume, left)
    rhs = branch_snapshot(db, volume, right)
    if lhs["head"]["base_version"] != rhs["head"]["base_version"]:
        raise ValueError("branches have different base versions")
    base = base_blocks(db, volume, lhs["head"]["base_version"])
    source_digest = digest({
        "base": lhs["head"]["base_version"],
        "left": lhs["head"]["head_digest"],
        "right": rhs["head"]["head_digest"],
    })
    return lhs, rhs, base, source_digest


class DecisionSink(Protocol):
    """Receives the per-block outcome of a streaming merge scan."""

    def output(self, key: str, value: str) -> None: ...

    def case(self, case: dict) -> None: ...


def decide_streams(base_items: Iterable, left_items: Iterable, right_items: Iterable,
                   resolutions: dict, sink: DecisionSink,
                   ws: WorkingSet | None = None) -> int:
    """Three-way ordered merge over lazy ``(key, value)`` block streams.

    The per-key decision logic is exactly the original per-event semantics of
    :func:`decide_blocks`; only the production of inputs is lazy.  At most one
    lease per stream plus one operation context and one staging slot are held
    at any moment, so the scan runs inside a constant working set and never
    confirms a block before every source stream has been fully covered.
    Returns the number of union keys scanned.
    """
    streams = [lease_stream(ws, items) for items in (base_items, left_items, right_items)]
    heads = [stream.next() for stream in streams]
    scanned = 0
    while any(head is not None for head in heads):
        key = min((head.key for head in heads if head is not None), key=int)
        scanned += 1
        with ws.op() if ws is not None else nullcontext():
            old = heads[0].value if heads[0] is not None and heads[0].key == key else None
            a = heads[1].value if heads[1] is not None and heads[1].key == key else None
            b = heads[2].value if heads[2] is not None and heads[2].key == key else None
            changed_a, changed_b = a != old, b != old
            case = None
            if not changed_a and not changed_b:
                chosen, state, choice = old, "inherited", "base"
            elif changed_a and not changed_b:
                chosen, state, choice = a, "left_only", "left"
            elif changed_b and not changed_a:
                chosen, state, choice = b, "right_only", "right"
            elif a == b:
                chosen, state, choice = a, "identical", "both"
            else:
                proof = digest({"block": int(key), "base": old, "left": a, "right": b})
                resolution = resolutions.get(key, {})
                choice = resolution.get("choice")
                if resolution.get("evidence_digest") != proof or choice not in {"left", "right", "base"}:
                    chosen, state, choice = None, "unresolved", None
                else:
                    chosen = {"left": a, "right": b, "base": old}[choice]
                    state = "resolved"
                case = {"block": int(key), "left": a, "right": b,
                        "choice": choice, "evidence_digest": proof, "state": state}
            if case is not None:
                with ws.stage() if ws is not None else nullcontext():
                    sink.case(case)
            if chosen is not None and state != "unresolved":
                with ws.stage() if ws is not None else nullcontext():
                    sink.output(key, chosen)
        for index, head in enumerate(heads):
            if head is not None and head.key == key:
                head.release()
                heads[index] = streams[index].next()
    return scanned


def decide_blocks(base: dict, lhs: dict, rhs: dict,
                  resolutions: dict) -> tuple[dict, list[dict]]:
    """Materializing wrapper over :func:`decide_streams` (original semantics)."""
    output: dict[str, str] = {}
    cases: list[dict] = []

    class _Collector:
        def output(self, key: str, value: str) -> None:
            output[key] = value

        def case(self, case: dict) -> None:
            cases.append(case)

    def _items(blocks: dict):
        return ((key, blocks[key]) for key in sorted(blocks, key=int))

    decide_streams(_items(base), _items(lhs), _items(rhs), resolutions, _Collector())
    return output, cases


def _decision_for(previous: dict | None, contract: dict) -> tuple[str, str]:
    """Guard an arbitration attempt against the persisted contract row."""
    decision, reason = contract["state"], contract["reason"]
    if previous and (previous["volume"] != contract["volume"]
                     or previous["left_branch"] != contract["left"]
                     or previous["right_branch"] != contract["right"]):
        decision, reason = "rejected", "merge id is bound to another source"
    elif previous and previous["state"] == "ready" and previous["left_digest"] == contract["source_digest"]:
        if previous["resolutions_json"] != canonical(contract["resolutions"]):
            decision, reason = "rejected", "ready contract cannot be silently rewritten"
    elif previous and previous["state"] == "ready" and previous["left_digest"] != contract["source_digest"]:
        decision, reason = "stale", "source branch advanced after arbitration"
    return decision, reason


def _persist_contract(db: sqlite3.Connection, contract: dict) -> None:
    db.execute("INSERT INTO merge_contracts"
               "(merge_id,volume,left_branch,right_branch,base_version,left_digest,right_digest,"
               "mode,resolutions_json,state,result_digest,reason)"
               " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)"
               " ON CONFLICT(merge_id) DO UPDATE SET"
               " left_digest=excluded.left_digest,right_digest=excluded.right_digest,"
               " mode=excluded.mode,resolutions_json=excluded.resolutions_json,"
               " state=excluded.state,result_digest=excluded.result_digest,reason=excluded.reason",
               (contract["merge_id"], contract["volume"], contract["left"], contract["right"],
                contract["base_version"], contract["source_digest"], contract["source_digest"],
                contract["mode"], canonical(contract["resolutions"]), contract["state"],
                contract["result_digest"] if contract["state"] == "ready" else None,
                contract["reason"]))


def _contract(db: sqlite3.Connection, request: dict[str, Any]) -> dict:
    merge_id = str(request["merge_id"])
    volume = str(request["volume"])
    left = str(request["left_branch"])
    right = str(request["right_branch"])
    mode = str(request.get("mode", "auto"))
    resolutions = request.get("resolutions", {})
    if mode not in {"auto", "manual"} or not isinstance(resolutions, dict) or left == right:
        raise ValueError("invalid merge contract")
    try:
        lhs, rhs, base, source_digest = source_state(db, volume, left, right)
    except ValueError as error:
        return {"merge_id": merge_id, "volume": volume, "left": left, "right": right,
                "mode": mode, "resolutions": resolutions, "state": "blocked",
                "reason": str(error), "source_digest": "",
                "base_version": "", "blocks": {}, "cases": [], "result_digest": None}
    if mode == "auto":
        resolutions = {}
    blocks, cases = decide_blocks(base, lhs["blocks"], rhs["blocks"], resolutions)
    unresolved = [c for c in cases if c["state"] == "unresolved"]
    state = "blocked" if unresolved else "ready"
    reason = "different writes need a bound manual decision" if unresolved else "merge contract is satisfiable"
    return {"merge_id": merge_id, "volume": volume, "left": left, "right": right,
            "mode": mode, "resolutions": resolutions, "state": state,
            "reason": reason, "source_digest": source_digest,
            "base_version": lhs["head"]["base_version"],
            "blocks": blocks, "cases": cases,
            "result_digest": digest(blocks) if state == "ready" else None}


def arbitrate(db: sqlite3.Connection, request: dict[str, Any]) -> dict:
    contract = _contract(db, request)
    merge_id = contract["merge_id"]
    with transaction(db):
        previous = row(db, "SELECT * FROM merge_contracts WHERE merge_id=?", (merge_id,))
        decision, reason = _decision_for(previous, contract)
        if decision not in {"rejected", "stale"}:
            _persist_contract(db, contract)
            db.execute("DELETE FROM conflict_cases WHERE merge_id=?", (merge_id,))
            for case in contract["cases"]:
                db.execute("INSERT INTO conflict_cases"
                           "(merge_id,block,left_value,right_value,choice,evidence_digest,state)"
                           " VALUES (?,?,?,?,?,?,?)",
                           (merge_id, case["block"], case["left"], case["right"],
                            case["choice"], case["evidence_digest"], case["state"]))
        evidence_id = record(db, "conflict", merge_id, request, decision, reason,
                             {"source_digest": contract["source_digest"], "cases": contract["cases"]})
    return report(db, "conflict", merge_id, decision, reason, evidence_id,
                  volume=contract["volume"], base_version=contract["base_version"],
                  source_digest=contract["source_digest"], result_digest=contract["result_digest"]
                  if decision == "ready" else None, cases=contract["cases"])


def recompute(db: sqlite3.Connection, merge_id: str) -> dict:
    saved = row(db, "SELECT * FROM merge_contracts WHERE merge_id=?", (merge_id,))
    if not saved:
        raise ValueError("unknown merge contract")
    request = {
        "merge_id": merge_id, "volume": saved["volume"],
        "left_branch": saved["left_branch"], "right_branch": saved["right_branch"],
        "mode": saved["mode"], "resolutions": json.loads(saved["resolutions_json"]),
    }
    current = _contract(db, request)
    if current["source_digest"] != saved["left_digest"]:
        current["state"], current["reason"] = "stale", "source branch changed"
    elif current["state"] == "ready" and digest(current["blocks"]) != saved["result_digest"]:
        current["state"], current["reason"] = "invalid", "stored result digest does not recompute"
    return current
