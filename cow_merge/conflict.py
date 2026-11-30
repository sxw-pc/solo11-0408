"""Merge contract arbitration over two materialized branches."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from .branch import base_blocks, branch_snapshot
from .store import canonical, digest, record, report, row, transaction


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


def decide_blocks(base: dict, lhs: dict, rhs: dict,
                  resolutions: dict) -> tuple[dict, list[dict]]:
    output: dict[str, str] = {}
    cases: list[dict] = []
    for key in sorted(set(base) | set(lhs) | set(rhs), key=int):
        old, a, b = base.get(key), lhs.get(key), rhs.get(key)
        changed_a, changed_b = a != old, b != old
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
            cases.append({"block": int(key), "left": a, "right": b,
                          "choice": choice, "evidence_digest": proof, "state": state})
        if chosen is not None and state != "unresolved":
            output[key] = chosen
    return output, cases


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
                "base_version": "", "blocks": {}, "cases": []}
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
            "blocks": blocks, "cases": cases}


def arbitrate(db: sqlite3.Connection, request: dict[str, Any]) -> dict:
    contract = _contract(db, request)
    merge_id = contract["merge_id"]
    decision = contract["state"]
    reason = contract["reason"]
    with transaction(db):
        previous = row(db, "SELECT * FROM merge_contracts WHERE merge_id=?", (merge_id,))
        if previous and (previous["volume"] != contract["volume"]
                         or previous["left_branch"] != contract["left"]
                         or previous["right_branch"] != contract["right"]):
            decision, reason = "rejected", "merge id is bound to another source"
        elif previous and previous["state"] == "ready" and previous["left_digest"] == contract["source_digest"]:
            if previous["resolutions_json"] != canonical(contract["resolutions"]):
                decision, reason = "rejected", "ready contract cannot be silently rewritten"
        elif previous and previous["state"] == "ready" and previous["left_digest"] != contract["source_digest"]:
            decision, reason = "stale", "source branch advanced after arbitration"
        if decision not in {"rejected", "stale"}:
            db.execute("INSERT INTO merge_contracts"
                       "(merge_id,volume,left_branch,right_branch,base_version,left_digest,right_digest,"
                       "mode,resolutions_json,state,result_digest,reason)"
                       " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)"
                       " ON CONFLICT(merge_id) DO UPDATE SET"
                       " left_digest=excluded.left_digest,right_digest=excluded.right_digest,"
                       " mode=excluded.mode,resolutions_json=excluded.resolutions_json,"
                       " state=excluded.state,result_digest=excluded.result_digest,reason=excluded.reason",
                       (merge_id, contract["volume"], contract["left"], contract["right"],
                        contract["base_version"], contract["source_digest"], contract["source_digest"],
                        contract["mode"], canonical(contract["resolutions"]), contract["state"],
                        digest(contract["blocks"]) if contract["state"] == "ready" else None,
                        contract["reason"]))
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
                  source_digest=contract["source_digest"], result_digest=digest(contract["blocks"])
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
