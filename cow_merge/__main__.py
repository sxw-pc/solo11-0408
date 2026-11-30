"""Command line entry points for each business subsystem."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .branch import branch_snapshot, register
from .audit import audit
from .conflict import arbitrate
from .publish import inspect, publish, rollback
from .store import connect, digest


def execute(db, action: str, request: dict) -> dict:
    if action == "branch":
        return register(db, request)
    if action == "branch-view":
        snapshot = branch_snapshot(db, str(request["volume"]), str(request["branch"]))
        return {"action": "branch-view", "decision": "ready",
                "volume": request["volume"], "branch": request["branch"],
                "base_version": snapshot["head"]["base_version"],
                "seq": snapshot["head"]["seq"],
                "head_digest": snapshot["head"]["head_digest"],
                "blocks": snapshot["blocks"]}
    if action == "conflict":
        for setup in request.get("setup_branches", []):
            result = register(db, setup)
            if result["decision"] != "accepted":
                return {"action": action, "decision": "blocked",
                        "reason": "branch setup failed", "upstream": result}
        payload = {k: v for k, v in request.items() if k != "setup_branches"}
        return arbitrate(db, payload)
    if action == "publish":
        for setup in request.get("setup_branches", []):
            result = register(db, setup)
            if result["decision"] != "accepted":
                return {"action": action, "decision": "blocked",
                        "reason": "branch setup failed", "upstream": result}
        if "setup_contract" in request:
            result = arbitrate(db, request["setup_contract"])
            if result["decision"] != "ready":
                return {"action": action, "decision": "blocked",
                        "reason": "contract setup failed", "upstream": result}
        payload = {k: v for k, v in request.items()
                   if k not in {"setup_branches", "setup_contract"}}
        return publish(db, payload)
    if action == "rollback":
        return rollback(db, request)
    if action == "inspect":
        return inspect(db, str(request["volume"]), str(request["version"]))
    if action == "audit":
        return audit(db, str(request["merge_id"]))
    if action == "demo":
        outputs = []
        for step in request["steps"]:
            outputs.append(execute(db, step["action"], step["request"]))
        return {"action": "demo", "decisions": outputs,
                "final_decision": outputs[-1]["decision"] if outputs else "empty",
                "run_digest": digest(outputs)}
    raise ValueError(f"unknown action: {action}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline CoW volume merge decisions")
    parser.add_argument("action", choices=["branch", "branch-view", "conflict", "publish",
                                            "rollback", "inspect", "audit", "demo"])
    parser.add_argument("--db", default="cow_merge.sqlite")
    parser.add_argument("--fixture", required=True)
    args = parser.parse_args(argv)
    try:
        request = json.loads(Path(args.fixture).read_text(encoding="utf-8"))
        db = connect(args.db)
        try:
            result = execute(db, args.action, request)
        finally:
            db.close()
    except (KeyError, ValueError, TypeError, OSError, json.JSONDecodeError) as error:
        result = {"action": args.action, "decision": "invalid_input",
                  "reason": str(error)}
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0 if result["decision"] not in {"invalid_input"} else 2


if __name__ == "__main__":
    sys.exit(main())
