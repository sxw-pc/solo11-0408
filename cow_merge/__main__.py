"""Command line entry points for each business subsystem."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .branch import branch_snapshot, register
from .audit import audit, audit_replicas
from .conflict import arbitrate
from .publish import (
    inspect,
    inspect_replicated,
    mount_replicated,
    publish,
    publish_replicated,
    rollback,
    rollback_replicated,
)
from .replication import Coordinator, ReplicaGroup, RecoveryCoordinator
from .store import connect, digest


def _group(request: dict, db_path: Path) -> ReplicaGroup:
    """Build three independent replica stores plus a coordinator store.

    ``--db`` is the first replica so single-node and replicated commands can
    share one path; replica paths and coordinator path are explicit overrides.
    """
    names = ("r1", "r2", "r3")
    overrides = request.get("replica_dbs", {})
    if any(str(overrides.get(name, "")) for name in names) and not all(
            str(overrides.get(name, "")) for name in names):
        raise ValueError("replica_dbs must name all three replicas")
    if overrides:
        paths = {name: Path(str(overrides[name])) for name in names}
    else:
        root = db_path.parent / (db_path.stem + "-replicas")
        root.mkdir(parents=True, exist_ok=True)
        paths = {name: root / f"{name}.sqlite" for name in names}
    coordinator_path = Path(str(request.get("coordinator_db",
                                            db_path.parent / (db_path.stem
                                                              + "-coordinator.sqlite"))))
    for path in [*paths.values(), coordinator_path]:
        path.parent.mkdir(parents=True, exist_ok=True)
    seed = paths["r1"]
    if not seed.exists() and db_path.exists():
        seed.parent.mkdir(parents=True, exist_ok=True)
        seed.write_bytes(db_path.read_bytes())
    return ReplicaGroup(paths, coordinator_path=coordinator_path)


def _coordinator(group: ReplicaGroup, request: dict) -> Coordinator:
    term = int(request.get("term", group.term))
    group.term = max(group.term, term)
    kind = RecoveryCoordinator if request.get("recover", False) else Coordinator
    return kind(group, str(request.get("coordinator", "c1")), term)


def execute_replicated(_seed_db, action: str, request: dict, db_path: Path) -> dict:
    group = _group(request, db_path)
    try:
        db = group.replicas["r1"]
        coordinator = _coordinator(group, request)
        if action == "publish-replicated":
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
            if request.get("recover", False):
                recovery = coordinator.recover()
                group.deliver()
                return {"action": action, "decision": "resumed",
                        "recovery": recovery}
            recipients = request.get("notify")
            payload = {k: v for k, v in request.items()
                       if k not in {"setup_branches", "setup_contract", "notify",
                                    "recover", "coordinator", "term", "replica_dbs",
                                    "coordinator_db"}}
            return publish_replicated(group, payload, coordinator=coordinator,
                                      recipients=recipients)
        if action == "mount-replicated":
            return mount_replicated(group, request, coordinator=coordinator)
        if action == "inspect-replicated":
            return inspect_replicated(group, str(request["replica"]),
                                      str(request["volume"]), str(request["version"]))
        if action == "rollback-replicated":
            return rollback_replicated(group, request, coordinator=coordinator)
        if action == "audit-replicated":
            return audit_replicas(group, str(request["merge_id"]),
                                  request.get("volume"), request.get("version"))
        raise ValueError(f"unknown replicated action: {action}")
    finally:
        group.close()


def execute(db, action: str, request: dict, db_path: Path | None = None) -> dict:
    if action in {"publish-replicated", "mount-replicated", "inspect-replicated",
                  "rollback-replicated", "audit-replicated"}:
        if db_path is None:
            raise ValueError("replicated actions need a database path")
        return execute_replicated(db, action, request, db_path)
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
            outputs.append(execute(db, step["action"], step["request"], db_path))
        return {"action": "demo", "decisions": outputs,
                "final_decision": outputs[-1]["decision"] if outputs else "empty",
                "run_digest": digest(outputs)}
    raise ValueError(f"unknown action: {action}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline CoW volume merge decisions")
    parser.add_argument("action", choices=["branch", "branch-view", "conflict", "publish",
                                            "rollback", "inspect", "audit", "demo",
                                            "publish-replicated", "mount-replicated",
                                            "inspect-replicated", "rollback-replicated",
                                            "audit-replicated"])
    parser.add_argument("--db", default="cow_merge.sqlite")
    parser.add_argument("--fixture", required=True)
    args = parser.parse_args(argv)
    try:
        request = json.loads(Path(args.fixture).read_text(encoding="utf-8"))
        db = connect(args.db)
        try:
            result = execute(db, args.action, request, Path(args.db))
        finally:
            db.close()
    except (KeyError, ValueError, TypeError, OSError, json.JSONDecodeError) as error:
        result = {"action": args.action, "decision": "invalid_input",
                  "reason": str(error)}
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0 if result["decision"] not in {"invalid_input"} else 2


if __name__ == "__main__":
    sys.exit(main())
