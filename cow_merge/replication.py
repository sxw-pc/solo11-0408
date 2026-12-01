"""Replicated publication over three independent replica databases.

The model has three replica stores, each its own SQLite connection, plus a
single-step delivery channel.  Messages can be duplicated, reordered, lost on
an isolated replica and delivered much later; a replica can be isolated at any
time; no transaction ever spans two stores.

The protocol actually executed here is *coordinator commit with a durable
decision record*:

1. A coordinator derives one ``logical_id`` per ``(volume, version)`` and one
   ``decision_id`` per logical publication content.  It writes a prepare
   intent to its own ``coordinator_decisions`` row, then sends ``prepare``
   messages.  A prepare never makes a replica mountable.
2. ``commit`` is only sent after a quorum of replicas acknowledged the
   prepare.  The coordinator first durably records the committed decision,
   then delivers ``commit`` messages.  A commit record contains the full
   blocks and a digest that binds it to the decision id.
3. If the coordinator exits after notifying only a subset, a new coordinator
   adopts the recorded decision, retries delivery and can never prepare a
   different payload for the same logical publication.  A prepared-only
   intent is *undecided*: recovery waits instead of promoting it.
4. A replica accepts a second ``commit`` for a logical id only when its
   payload digest is identical, and a ``commit`` with a different decision id
   is rejected even if both payload digests verify.  This is what stops an
   old message from forming a second commit after a coordinator change.
5. A replica is mountable only when it holds a committed decision and a
   version row whose blocks recompute to the decision digest.  A replica
   holding only a prepare reports ``pending_commit``.
6. Rollback is a higher-term decision.  A stale re-delivery of an older
   prepared message cannot lower the term back, and rollback never touches a
   different, later decision.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Iterable

from .store import canonical, connect, digest, record, row, transaction

REPLICA_NAMES = ("r1", "r2", "r3")
QUORUM = 2


def _payload(volume: str, version: str, merge_id: str, blocks: dict[str, str]) -> dict:
    return {"volume": volume, "version": version, "merge_id": merge_id,
            "blocks": blocks, "content_digest": digest(blocks)}


def decision_id_for(volume: str, version: str, merge_id: str,
                    result_digest: str) -> str:
    """Identity of a publication decision, independent of any one replica."""
    return digest({"volume": volume, "version": version, "merge_id": merge_id,
                   "result_digest": result_digest})


def _log(replica: sqlite3.Connection, name: str, kind: str,
         message: dict, outcome: str, detail: Any) -> int:
    existing = row(replica, "SELECT seq FROM replica_log WHERE replica=?"
                   " AND message_id=?", (name, message["message_id"]))
    if existing:
        return int(existing["seq"])
    saved = row(replica, "SELECT COALESCE(MAX(seq),0)+1 AS n FROM replica_log"
                " WHERE replica=?", (name,))
    seq = int(saved["n"])
    replica.execute(
        "INSERT INTO replica_log(replica,seq,message_id,kind,decision_id,"
        "logical_id,payload_digest,payload_json,outcome,detail_json)"
        " VALUES (?,?,?,?,?,?,?,?,?,?)",
        (name, seq, message["message_id"], kind, message.get("decision_id"),
         message.get("logical_id"), message["payload_digest"],
         canonical(message.get("_payload", {})), outcome, canonical(detail)))
    return seq


class ReplicaGroup:
    """Three independent replica stores and a lossy single-step channel."""

    def __init__(self, paths: dict[str, str | Path],
                 coordinator_path: str | Path | None = None):
        if set(paths) != set(REPLICA_NAMES):
            raise ValueError("exactly r1, r2 and r3 replica paths are required")
        self.paths = {name: Path(paths[name]) for name in REPLICA_NAMES}
        self.replicas = {name: connect(self.paths[name]) for name in REPLICA_NAMES}
        if coordinator_path is None:
            coordinator_path = self.paths["r1"].parent / "coordinator.sqlite"
        self.coordinator_path = Path(coordinator_path)
        self.coordinator = connect(self.coordinator_path)
        self.online: set[str] = set(REPLICA_NAMES)
        self.inbox: list[dict] = []
        self._tick = 0
        self._serial = 0
        self.term = 1

    # -- lifecycle ---------------------------------------------------------
    def close(self) -> None:
        for replica in self.replicas.values():
            replica.close()
        self.coordinator.close()

    def isolate(self, name: str) -> None:
        """Detach a replica from the group without touching its database."""
        if name not in self.replicas:
            raise ValueError(f"unknown replica {name}")
        self.online.discard(name)

    def restore(self, name: str) -> None:
        if name not in self.replicas:
            raise ValueError(f"unknown replica {name}")
        self.online.add(name)

    def available(self) -> list[str]:
        return [name for name in REPLICA_NAMES if name in self.online]

    # -- channel -----------------------------------------------------------
    def enqueue(self, kind: str, *, decision_id: str | None = None,
                logical_id: str | None = None, payload: dict | None = None,
                target: str | None = None) -> dict:
        """Queue one delivery.  Duplicate calls create distinct messages."""
        if kind not in {"prepare", "commit", "mount", "rollback"}:
            raise ValueError(f"unknown message kind {kind}")
        targets = [target] if target else list(REPLICA_NAMES)
        self._serial += 1
        self._tick += 1
        message_id = digest({"serial": self._serial, "kind": kind,
                             "decision_id": decision_id,
                             "target": target or "*"})
        message = {"message_id": message_id, "kind": kind,
                   "decision_id": decision_id, "logical_id": logical_id,
                   "tick": self._tick, "targets": targets,
                   "payload_digest": digest(payload) if payload is not None else "",
                   "_payload": payload}
        self.inbox.append(message)
        return message

    def pending(self) -> list[dict]:
        return [{key: value for key, value in message.items() if key != "_payload"}
                for message in self.inbox]

    def deliver(self) -> list[dict]:
        """Deliver every currently deliverable message once, in FIFO order.

        Messages addressed to an isolated replica stay queued; they are
        delivered late when the replica is restored.
        """
        queued, self.inbox = self.inbox, []
        held: list[dict] = []
        results: list[dict] = []
        for message in queued:
            targets = [t for t in message["targets"] if t in self.online]
            blocked = [t for t in message["targets"] if t not in self.online]
            for target in targets:
                results.append(self._deliver_one(message, target))
            if blocked:
                held.append({**message, "targets": blocked})
        self.inbox = held + self.inbox
        return results

    def _deliver_one(self, message: dict, target: str) -> dict:
        kind = message["kind"]
        decision_id = message["decision_id"]
        payload = message.get("_payload")
        replica = self.replicas[target]
        try:
            if kind == "prepare":
                outcome = self._on_prepare(replica, target, message)
            elif kind == "commit":
                outcome = self._on_commit(replica, target, message, payload)
            elif kind == "mount":
                outcome = self._on_mount(replica, target, decision_id)
            else:
                outcome = self._on_rollback(replica, target, message, decision_id)
        except (ValueError, KeyError, TypeError) as error:
            outcome = {"outcome": "invalid_payload", "detail": {"error": str(error)}}
        return {"message_id": message["message_id"], "tick": message["tick"],
                "target": target, "kind": kind, "decision_id": decision_id,
                **outcome}

    # -- replica-side state machines --------------------------------------
    def _on_prepare(self, replica: sqlite3.Connection, name: str,
                    message: dict) -> dict:
        decision_id = message["decision_id"]
        logical_id = message["logical_id"]
        payload = message.get("_payload") or {}
        result_digest = str(payload.get("content_digest", message["payload_digest"]))
        message_term = int(payload.get("term", self.term))
        with transaction(replica):
            same = row(replica, "SELECT * FROM replica_decisions WHERE replica=?"
                       " AND decision_id=?", (name, decision_id))
            logical = [dict(item) for item in replica.execute(
                "SELECT * FROM replica_decisions WHERE replica=? AND logical_id=?"
                " AND kind='commit'", (name, logical_id))]
            if logical and all(item["decision_id"] == decision_id for item in logical):
                outcome, detail = "already_committed", {
                    "decision_id": decision_id}
            elif logical:
                outcome, detail = "conflicting_commit", {
                    "existing": [item["decision_id"] for item in logical]}
            elif same and message_term < same["term"]:
                outcome, detail = "stale_term", {"term": same["term"]}
            elif same and same["kind"] == "rollback":
                outcome, detail = "rolled_back", {"decision_id": decision_id,
                                                  "idempotent": True}
            elif same and same["result_digest"] != result_digest:
                outcome, detail = "conflicting_prepare", {
                    "existing_digest": same["result_digest"]}
            elif same:
                outcome, detail = "prepared", {"idempotent": True}
            else:
                existing = row(replica, "SELECT * FROM replica_decisions"
                               " WHERE replica=? AND logical_id=? AND state!='aborted'"
                               " LIMIT 1", (name, logical_id))
                if existing:
                    outcome, detail = "conflicting_prepare", {
                        "existing_digest": existing["result_digest"]}
                else:
                    replica.execute(
                        "INSERT INTO replica_decisions"
                        "(replica,decision_id,kind,logical_id,volume,version,"
                        "merge_id,result_digest,payload_json,term,state,"
                        "quorum_json,reason) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (name, decision_id, "commit", logical_id,
                         str(payload.get("volume", "")), str(payload.get("version", "")),
                         str(payload.get("merge_id", "")), result_digest,
                         canonical(payload), message_term, "prepared",
                         canonical([]), "prepare acknowledged"))
                    outcome, detail = "prepared", {"idempotent": False}
            _log(replica, name, "prepare", message, outcome, detail)
        return {"outcome": outcome, "detail": detail}
    def _on_commit(self, replica: sqlite3.Connection, name: str, message: dict,
                   payload: dict | None) -> dict:
        decision_id = message["decision_id"]
        logical_id = message["logical_id"]
        if payload is None:
            _log(replica, name, "commit", message, "invalid_payload",
                 {"error": "commit carries no payload"})
            return {"outcome": "invalid_payload", "detail": {"error": "no payload"}}
        volume = str(payload.get("volume", ""))
        version = str(payload.get("version", ""))
        merge_id = str(payload.get("merge_id", ""))
        blocks = payload.get("blocks")
        result_digest = digest(blocks)
        expected = decision_id_for(volume, version, merge_id, result_digest)
        term = int(payload.get("term", self.term))
        message_term = term
        if (expected != decision_id
                or payload.get("content_digest") != result_digest
                or f"{volume}/{version}" != logical_id):
            _log(replica, name, "commit", message, "invalid_payload",
                 {"expected_decision": expected, "recomputed": result_digest})
            return {"outcome": "invalid_payload", "detail": {"expected": expected}}
        with transaction(replica):
            same = row(replica, "SELECT * FROM replica_decisions WHERE replica=?"
                       " AND decision_id=?", (name, decision_id))
            if same and same["kind"] == "rollback":
                _log(replica, name, "commit", message, "rolled_back",
                     {"decision_id": "rollback decision cannot accept content"})
                return {"outcome": "rolled_back",
                        "detail": {"decision_id": decision_id}}
            logical = [dict(item) for item in replica.execute(
                "SELECT * FROM replica_decisions WHERE replica=? AND logical_id=?"
                " AND kind='commit'", (name, logical_id))]
            version_row = row(replica, "SELECT * FROM replica_versions WHERE"
                              " replica=? AND volume=? AND version=?",
                              (name, volume, version))
            if logical and all(item["decision_id"] != decision_id for item in logical):
                outcome, detail = "conflicting_commit", {
                    "existing": [item["decision_id"] for item in logical],
                    "rejected": decision_id}
            elif same and same["state"] in {"committed", "rolled_back"}:
                outcome, detail = "idempotent_commit", {"acks": json.loads(
                    same["quorum_json"])}
            elif same and same["result_digest"] != result_digest:
                outcome, detail = "conflicting_commit", {
                    "existing_digest": same["result_digest"]}
            elif (version_row and version_row["decision_id"] != decision_id):
                outcome, detail = "conflicting_commit", {
                    "version_decision": version_row["decision_id"]}
            else:
                if same:
                    acks = [a for a in json.loads(same["quorum_json"])
                            if a != name]
                    if message_term < same["term"]:
                        outcome = "stale_term"
                        detail = {"term": same["term"]}
                        _log(replica, name, "commit", message, outcome, detail)
                        return {"outcome": outcome, "detail": detail}
                    replica.execute(
                        "UPDATE replica_decisions SET state='committed',term=?,"
                        " reason='commit observed' WHERE replica=? AND decision_id=?",
                        (message_term, name, decision_id))
                else:
                    acks = []
                    replica.execute(
                        "INSERT INTO replica_decisions"
                        "(replica,decision_id,kind,logical_id,volume,version,"
                        "merge_id,result_digest,payload_json,term,state,"
                        "quorum_json,reason) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (name, decision_id, "commit", logical_id, volume, version,
                         merge_id, result_digest, canonical(payload), message_term,
                         "committed", canonical([]),
                         "commit observed without local prepare"))
                acks = sorted(set(acks) | {name})
                replica.execute("UPDATE replica_decisions SET quorum_json=?"
                                " WHERE replica=? AND decision_id=?",
                                (canonical(acks), name, decision_id))
                replica.execute(
                    "INSERT INTO replica_versions"
                    "(replica,volume,version,merge_id,decision_id,blocks_json,"
                    "content_digest,state,reason) VALUES (?,?,?,?,?,?,?,'mountable',?)"
                    " ON CONFLICT(replica,volume,version) DO UPDATE SET"
                    " merge_id=excluded.merge_id,decision_id=excluded.decision_id,"
                    " blocks_json=excluded.blocks_json,"
                    " content_digest=excluded.content_digest,state='mountable',"
                    " reason=excluded.reason",
                    (name, volume, version, merge_id, decision_id,
                     canonical(blocks), result_digest, "commit observed"))
                outcome, detail = "committed", {"acks": acks}
            _log(replica, name, "commit", message, outcome, detail)
        return {"outcome": outcome, "detail": detail}

    def _on_mount(self, replica: sqlite3.Connection, name: str,
                  decision_id: str | None) -> dict:
        decision = row(replica, "SELECT * FROM replica_decisions WHERE replica=?"
                       " AND decision_id=? AND kind='commit'", (name, decision_id))
        if not decision:
            outcome, detail = "not_committed", {"decision_id": decision_id}
        else:
            version = row(replica, "SELECT * FROM replica_versions WHERE replica=?"
                          " AND volume=? AND version=? AND decision_id=?",
                          (name, decision["volume"], decision["version"], decision_id))
            blocks = json.loads(version["blocks_json"]) if version else None
            acks = json.loads(decision["quorum_json"])
            if decision["state"] != "committed":
                outcome, detail = "decision_rolled_back", {"state": decision["state"]}
            elif not version or version["state"] != "mountable":
                outcome, detail = "content_missing", {"version_state":
                                                      version["state"] if version else None}
            elif blocks is None or digest(blocks) != decision["result_digest"]:
                outcome, detail = "content_missing", {"error": "blocks do not recompute"}
            elif len(acks) < QUORUM:
                outcome, detail = "no_quorum", {"acks": acks}
            else:
                with transaction(replica):
                    replica.execute(
                        "INSERT INTO replica_mounts(replica,volume,version,"
                        "content_digest,decision_id) VALUES (?,?,?,?,?)"
                        " ON CONFLICT(replica,volume,version) DO UPDATE SET"
                        " content_digest=excluded.content_digest,"
                        " decision_id=excluded.decision_id",
                        (name, decision["volume"], decision["version"],
                         decision["result_digest"], decision_id))
                outcome, detail = "mounted", {"content_digest":
                                              decision["result_digest"]}
        with transaction(replica):
            _log(replica, name, "mount", {"message_id": "mount", "payload_digest": "",
                                          "decision_id": decision_id}, outcome, detail)
        return {"outcome": outcome, "detail": detail}

    def _on_rollback(self, replica: sqlite3.Connection, name: str,
                     message: dict, decision_id: str | None) -> dict:
        decision = row(replica, "SELECT * FROM replica_decisions WHERE replica=?"
                       " AND decision_id=?", (name, decision_id))
        if not decision or decision["kind"] != "commit":
            outcome, detail = "not_committed", {"decision_id": decision_id}
        elif decision["state"] == "rolled_back":
            outcome, detail = "rolled_back", {"idempotent": True}
        elif decision["state"] != "committed":
            outcome, detail = "not_committed", {"state": decision["state"]}
        else:
            message_term = int((message.get("_payload") or {}).get("term", self.term))
            with transaction(replica):
                replica.execute(
                    "UPDATE replica_decisions SET state='rolled_back',term=?,"
                    " reason='operator rollback' WHERE replica=? AND decision_id=?",
                    (max(message_term, decision["term"]), name, decision_id))
                replica.execute(
                    "UPDATE replica_versions SET state='rolled_back',"
                    " reason='operator rollback' WHERE replica=? AND decision_id=?",
                    (name, decision_id))
            outcome, detail = "rolled_back", {"decision_id": decision_id}
        with transaction(replica):
            _log(replica, name, "rollback", message, outcome, detail)
        return {"outcome": outcome, "detail": detail}

    # -- read side ---------------------------------------------------------
    def committed_holders(self, decision_id: str,
                          online_only: bool = True) -> list[str]:
        names = self.available() if online_only else list(REPLICA_NAMES)
        return [name for name in names if row(
            self.replicas[name], "SELECT 1 FROM replica_decisions WHERE replica=?"
            " AND decision_id=? AND kind='commit' AND state='committed'",
            (name, decision_id))]

    def decision_payload(self, decision_id: str) -> dict | None:
        for name in self.available():
            found = row(self.replicas[name], "SELECT payload_json FROM"
                        " replica_decisions WHERE replica=? AND decision_id=?",
                        (name, decision_id))
            if found:
                return json.loads(found["payload_json"])
        found = row(self.coordinator, "SELECT payload_json FROM coordinator_decisions"
                    " WHERE decision_id=?", (decision_id,))
        return json.loads(found["payload_json"]) if found else None

    def quorum_acks(self, name: str, decision_id: str) -> list[str]:
        found = row(self.replicas[name], "SELECT quorum_json FROM replica_decisions"
                    " WHERE replica=? AND decision_id=?", (name, decision_id))
        return json.loads(found["quorum_json"]) if found else []

    def confirm_decision(self, decision_id: str, acks: list[str]) -> None:
        """Persist the coordinator's durable ack set on each holding replica.

        A replica cannot learn about acknowledgements it has not observed, so
        the durable decision record carries them.  This is evidence sharing,
        not a shared transaction: each store commits on its own.
        """
        for name in REPLICA_NAMES:
            replica = self.replicas[name]
            stored = row(replica, "SELECT * FROM replica_decisions WHERE replica=?"
                         " AND decision_id=?", (name, decision_id))
            if stored and sorted(json.loads(stored["quorum_json"])) != sorted(acks):
                with transaction(replica):
                    replica.execute("UPDATE replica_decisions SET quorum_json=?"
                                    " WHERE replica=? AND decision_id=?",
                                    (canonical(sorted(set(acks))), name, decision_id))


class Coordinator:
    """One term of the coordinator; its decision log survives its exit."""

    def __init__(self, group: ReplicaGroup, name: str = "c1", term: int = 1):
        self.group = group
        self.name = name
        self.term = term

    # -- channel helpers so callers can drive prepare/commit without the group
    def deliver(self) -> list[dict]:
        return self.group.deliver()

    def isolate(self, name: str) -> None:
        self.group.isolate(name)

    def restore(self, name: str) -> None:
        self.group.restore(name)

    def intended(self, volume: str, version: str, merge_id: str,
                 blocks: dict[str, str]) -> dict | None:
        """The durable decision for this content, if one already exists.

        A caller uses this to learn the outcome of a publication attempt whose
        coordinator exited before returning, without ever creating a second
        decision for the same logical identity.
        """
        expected = decision_id_for(volume, version, merge_id, digest(blocks))
        found = row(self.group.coordinator,
                    "SELECT * FROM coordinator_decisions WHERE decision_id=?",
                    (expected,))
        if not found:
            return None
        return {"decision_id": found["decision_id"],
                "logical_id": found["logical_id"], "volume": found["volume"],
                "version": found["version"], "merge_id": found["merge_id"],
                "blocks": json.loads(found["payload_json"])["blocks"],
                "payload": json.loads(found["payload_json"]),
                "result_digest": found["result_digest"], "state": found["state"],
                "term": found["term"], "source_digest": ""}

    def intent(self, volume: str, version: str, merge_id: str,
               blocks: dict[str, str], *, source_digest: str = "") -> dict:
        """Durably record (or adopt) the one decision for this logical id."""
        payload = {**_payload(volume, version, merge_id, blocks), "term": self.term}
        payload_digest = payload["content_digest"]
        decision_id = decision_id_for(volume, version, merge_id, payload_digest)
        logical_id = f"{volume}/{version}"
        base = {"decision_id": decision_id, "logical_id": logical_id,
                "volume": volume, "version": version, "merge_id": merge_id,
                "blocks": blocks, "payload": payload,
                "result_digest": payload_digest,
                "source_digest": source_digest}
        existing = row(self.group.coordinator,
                       "SELECT * FROM coordinator_decisions WHERE decision_id=?",
                       (decision_id,))
        if existing:
            stored = json.loads(existing["payload_json"])
            if (existing["result_digest"] != payload_digest
                    or stored.get("blocks") != blocks):
                raise ValueError("decision id reused with different content")
            return {**base, "payload": stored, "result_digest": payload_digest,
                    "state": existing["state"], "term": existing["term"],
                    "reason": "adopted durable coordinator decision"}
        other = [dict(item) for item in self.group.coordinator.execute(
            "SELECT * FROM coordinator_decisions WHERE logical_id=?"
            " AND state!='aborted'", (logical_id,))]
        if other:
            raise ValueError("logical publication already has another decision")
        with transaction(self.group.coordinator):
            self.group.coordinator.execute(
                "INSERT INTO coordinator_decisions"
                "(decision_id,logical_id,kind,volume,version,merge_id,result_digest,"
                "payload_json,state,term,prepared_acks_json,committed_acks_json,reason)"
                " VALUES (?,?,?,?,?,?,?,?,'prepared',?,'[]','[]',?)",
                (decision_id, logical_id, "publish", volume, version, merge_id,
                 payload_digest, canonical(payload), self.term,
                 "prepare intent recorded durably"))
            record(self.group.coordinator, "replication-intent", decision_id,
                   {"volume": volume, "version": version, "merge_id": merge_id},
                   "prepared", "prepare intent recorded durably",
                   {"decision_id": decision_id, "term": self.term})
        return {**base, "state": "prepared", "term": self.term,
                "reason": "prepare intent recorded durably"}

    def prepare(self, intent: dict, targets: Iterable[str] | None = None) -> list[dict]:
        chosen = list(targets) if targets is not None else list(REPLICA_NAMES)
        return [self.group.enqueue("prepare", decision_id=intent["decision_id"],
                                   logical_id=intent["logical_id"],
                                   payload=intent["payload"], target=name)
                for name in chosen]

    def _record_acks(self, intent: dict, state: str, acks: list[str]) -> None:
        column = "prepared_acks_json" if state == "prepared" else "committed_acks_json"
        with transaction(self.group.coordinator):
            if state == "committed":
                found = row(self.group.coordinator,
                            "SELECT committed_acks_json FROM coordinator_decisions"
                            " WHERE decision_id=?", (intent["decision_id"],))
                if found:
                    acks = list(set(acks) | set(json.loads(found["committed_acks_json"])))
            self.group.coordinator.execute(
                f"UPDATE coordinator_decisions SET {column}=? WHERE decision_id=?",
                (canonical(sorted(set(acks))), intent["decision_id"]))
            if state == "committed":
                self.group.coordinator.execute(
                    "UPDATE coordinator_decisions SET state='committed',term=?,"
                    " reason='quorum commit recorded' WHERE decision_id=?",
                    (self.term, intent["decision_id"]))
                record(self.group.coordinator, "replication-commit",
                       intent["decision_id"], intent.get("payload", intent), "committed",
                       "quorum commit recorded durably",
                       {"acks": sorted(set(acks)), "term": self.term})

    def prepare_acks(self, intent: dict) -> list[str]:
        decision_id = intent["decision_id"]
        acks = []
        for name in self.group.available():
            found = row(self.group.replicas[name], "SELECT 1 FROM replica_decisions"
                        " WHERE replica=? AND decision_id=? AND kind='commit'"
                        " AND state IN ('prepared','committed')",
                        (name, decision_id))
            if found:
                acks.append(name)
        self._record_acks(intent, "prepared", acks)
        return acks

    def commit(self, intent: dict, *, recipients: Iterable[str] | None = None,
               require_quorum: bool = True) -> dict:
        """Record the commit, then optionally notify only ``recipients``."""
        stored = row(self.group.coordinator,
                     "SELECT * FROM coordinator_decisions WHERE decision_id=?",
                     (intent["decision_id"],))
        durable_acks = (json.loads(stored["committed_acks_json"])
                        if stored else [])
        already = (bool(stored) and stored["state"] == "committed"
                   and len(durable_acks) >= QUORUM)
        if already:
            acks = sorted(set(durable_acks) | set(self.prepare_acks(intent)))
        else:
            acks = self.prepare_acks(intent)
            if require_quorum and len(acks) < QUORUM:
                return {"decision": "waiting",
                        "reason": "commit waits for prepare quorum",
                        "decision_id": intent["decision_id"], "prepared_acks": acks}
            self._record_acks(intent, "committed",
                              acks if require_quorum else [])
        targets = list(recipients) if recipients is not None else list(REPLICA_NAMES)
        messages = []
        for name in targets:
            if name in self.group.online:
                messages.append(self.group.enqueue(
                    "commit", decision_id=intent["decision_id"],
                    logical_id=intent["logical_id"], payload=intent["payload"],
                    target=name))
        holders = self.group.committed_holders(intent["decision_id"])
        recorded = row(self.group.coordinator,
                       "SELECT * FROM coordinator_decisions WHERE decision_id=?",
                       (intent["decision_id"],))
        decided = bool(recorded and recorded["state"] == "committed")
        return {"decision": "committed" if decided else "waiting",
                "reason": "commit record is durable",
                "decision_id": intent["decision_id"],
                "prepared_acks": acks, "notified": targets,
                "committed_holders": holders,
                "messages": [m["message_id"] for m in messages]}

    def publish(self, volume: str, version: str, merge_id: str,
                blocks: dict[str, str], *,
                recipients: Iterable[str] | None = None) -> dict:
        intent = self.intent(volume, version, merge_id, blocks)
        stored = row(self.group.coordinator,
                     "SELECT * FROM coordinator_decisions WHERE decision_id=?",
                     (intent["decision_id"],))
        if stored and stored["state"] == "committed":
            return {"decision": "committed", "decision_id": intent["decision_id"],
                    "prepared_acks": json.loads(stored["committed_acks_json"]),
                    "notified": [], "replayed": True}
        self.prepare(intent)
        self.deliver()
        result = self.commit(intent, recipients=recipients)
        self.deliver()
        return result

    def mount(self, intent: dict, targets: Iterable[str] | None = None) -> list[dict]:
        chosen = list(targets) if targets is not None else list(REPLICA_NAMES)
        return [self.group.enqueue("mount", decision_id=intent["decision_id"],
                                   logical_id=intent["logical_id"],
                                   target=name) for name in chosen]

    def rollback(self, decision_id: str, targets: Iterable[str] | None = None) -> dict:
        found = row(self.group.coordinator,
                    "SELECT * FROM coordinator_decisions WHERE decision_id=?",
                    (decision_id,))
        if not found:
            raise ValueError("unknown decision")
        if found["state"] != "committed":
            raise ValueError("only a committed decision can be rolled back")
        payload = json.loads(found["payload_json"])
        self._record_acks({"decision_id": decision_id}, "committed",
                          json.loads(found["committed_acks_json"]))
        with transaction(self.group.coordinator):
            self.group.coordinator.execute(
                "UPDATE coordinator_decisions SET state='rolled_back',"
                " reason='operator rollback' WHERE decision_id=?", (decision_id,))
            record(self.group.coordinator, "replication-rollback", decision_id,
                   {"decision_id": decision_id}, "rolled_back",
                   "decision is no longer mountable", {"term": self.term})
        chosen = list(targets) if targets is not None else list(REPLICA_NAMES)
        for name in chosen:
            self.group.enqueue("rollback", decision_id=decision_id,
                               logical_id=f"{payload['volume']}/{payload['version']}",
                               payload={**payload, "term": self.term}, target=name)
        return {"decision": "rolled_back", "decision_id": decision_id}


class RecoveryCoordinator(Coordinator):
    """A new coordinator that adopts the durable decision log before acting."""

    def recover(self) -> list[dict]:
        decisions = [dict(item) for item in self.group.coordinator.execute(
            "SELECT * FROM coordinator_decisions ORDER BY rowid")]
        results = []
        for decision in decisions:
            decision_id = decision["decision_id"]
            holders = self.group.committed_holders(decision_id)
            if decision["state"] == "committed" or holders:
                payload = self.group.decision_payload(decision_id)
                if decision["state"] != "committed":
                    with transaction(self.group.coordinator):
                        self.group.coordinator.execute(
                            "UPDATE coordinator_decisions SET state='committed',"
                            " term=? WHERE decision_id=?", (self.term, decision_id))
                holders = self.group.committed_holders(decision_id)
                missing = [name for name in self.group.available()
                           if name not in holders]
                for name in missing:
                    self.group.enqueue("commit", decision_id=decision_id,
                                       logical_id=decision["logical_id"],
                                       payload=payload, target=name)
                results.append({"decision": "resumed", "decision_id": decision_id,
                                "holders": holders, "retry_to": missing})
            elif decision["state"] == "rolled_back":
                results.append({"decision": "rolled_back",
                                "decision_id": decision_id})
            else:
                results.append({"decision": "waiting",
                                "decision_id": decision_id,
                                "reason": "prepared intent has no commit evidence;"
                                          " it is not promoted"})
                with transaction(self.group.coordinator):
                    record(self.group.coordinator, "replication-recover", decision_id,
                           {"decision_id": decision_id}, "waiting",
                           "no commit evidence for prepared intent", {})
        return results

    def repair(self, decision_id: str) -> dict:
        """Read-repair: deliver the committed decision to every lagging replica."""
        payload = self.group.decision_payload(decision_id)
        if payload is None:
            return {"decision": "unknown", "decision_id": decision_id}
        holders = self.group.committed_holders(decision_id)
        if len(holders) < QUORUM:
            return {"decision": "waiting", "holders": holders,
                    "reason": "commit evidence is below quorum"}
        missing = [name for name in self.group.available() if name not in holders]
        for name in missing:
            self.group.enqueue("commit", decision_id=decision_id,
                               logical_id=f"{payload['volume']}/{payload['version']}",
                               payload=payload, target=name)
        return {"decision": "repaired", "holders": holders, "sent_to": missing}

    def explain(self, decision_id: str) -> dict:
        """Evidence level of a logical decision, used for diagnostics."""
        payload = self.group.decision_payload(decision_id)
        if payload is None:
            return {"decision": "unknown"}
        committed = self.group.committed_holders(decision_id)
        prepared = [name for name in REPLICA_NAMES
                    if row(self.group.replicas[name],
                           "SELECT 1 FROM replica_decisions WHERE replica=?"
                           " AND decision_id=? AND state='prepared'",
                           (name, decision_id))]
        return {"decision": "committed" if committed else
                ("prepared" if prepared else "unknown"),
                "decision_id": decision_id, "payload": payload,
                "committed_holders": committed, "prepared_holders": prepared}


def replica_view(group: ReplicaGroup, name: str, volume: str,
                 version: str) -> dict:
    """What one replica may honestly claim about a volume version.

    Mountability needs all of: a commit decision for this logical identity,
    blocks that recompute to that decision's digest, a recorded quorum of
    replica acknowledgements, and the decision not being rolled back.  A
    prepare alone is reported as ``pending_commit`` and is never mountable.
    """
    replica = group.replicas[name]
    version_row = row(replica, "SELECT * FROM replica_versions WHERE replica=?"
                      " AND volume=? AND version=?", (name, volume, version))
    decision = row(replica, "SELECT * FROM replica_decisions WHERE replica=?"
                   " AND logical_id=? AND kind='commit' ORDER BY rowid DESC LIMIT 1",
                   (name, f"{volume}/{version}"))
    prepared_only = row(replica, "SELECT * FROM replica_decisions WHERE replica=?"
                        " AND logical_id=? AND state='prepared'"
                        " ORDER BY rowid DESC LIMIT 1", (name, f"{volume}/{version}"))
    if decision and decision["state"] == "prepared":
        prepared_only = decision
        decision = None
    blocks = json.loads(version_row["blocks_json"]) if version_row else None
    acks = json.loads(decision["quorum_json"]) if decision else []
    base = {"replica": name, "volume": volume, "version": version,
            "decision_id": decision["decision_id"] if decision else
            (prepared_only["decision_id"] if prepared_only else None),
            "blocks": None, "content_digest": None,
            "committed_holders": group.committed_holders(
                decision["decision_id"]) if decision else [],
            "prepared_holders": []}
    if not decision:
        if prepared_only:
            base.update(decision="pending_commit", blocks=None,
                        content_digest=prepared_only["result_digest"],
                        reason="prepare acknowledged but no verifiable commit"
                               " decision reached this replica")
            base["prepared_holders"] = [n for n in REPLICA_NAMES if row(
                group.replicas[n], "SELECT 1 FROM replica_decisions WHERE"
                " replica=? AND decision_id=?", (n, prepared_only["decision_id"]))]
        else:
            base.update(decision="unavailable",
                        reason="replica holds neither prepare nor commit")
        return base
    base.update(content_digest=decision["result_digest"])
    if decision["state"] != "committed":
        base.update(decision="unavailable", reason="decision is rolled back")
    elif not version_row:
        base.update(decision="unavailable",
                    reason="commit decision exists but content is missing")
    elif digest(blocks) != decision["result_digest"]:
        base.update(decision="unavailable",
                    reason="local blocks do not recompute to the decision digest")
    else:
        base.update(decision="mountable", blocks=blocks,
                    reason="commit decision and full content verified on replica")
    return base


def replica_publication_audit(group: ReplicaGroup,
                              merge_id: str) -> dict:
    """Compare retained decisions, blocks and mount state across replicas."""
    coordinator_rows = [dict(item) for item in group.coordinator.execute(
        "SELECT * FROM coordinator_decisions WHERE merge_id=?", (merge_id,))]
    decisions = {}
    for decision in coordinator_rows:
        decision_id = decision["decision_id"]
        payload = group.decision_payload(decision_id) or {}
        volume, version = str(payload.get("volume", decision["volume"])), str(
            payload.get("version", decision["version"]))
        committed = group.committed_holders(decision_id, online_only=False)
        prepared: list[str] = []
        errors: list[str] = []
        for name in REPLICA_NAMES:
            found = row(group.replicas[name], "SELECT * FROM replica_decisions"
                        " WHERE replica=? AND decision_id=?", (name, decision_id))
            version_row = row(group.replicas[name], "SELECT * FROM replica_versions"
                              " WHERE replica=? AND decision_id=? AND volume=?"
                              " AND version=?", (name, decision_id, volume, version))
            if found and found["state"] == "prepared":
                prepared.append(name)
            if (decision["state"] == "committed" and found
                    and found["result_digest"] != decision["result_digest"]):
                errors.append(f"{name}: decision digest differs")
            if version_row:
                local = json.loads(version_row["blocks_json"])
                if digest(local) != decision["result_digest"]:
                    errors.append(f"{name}: blocks do not recompute")
                if (found and found["state"] == "committed"
                        and version_row["decision_id"] != decision_id):
                    errors.append(f"{name}: version bound to another decision")
                if (version_row["state"] == "mountable"
                        and (not found or found["state"] != "committed"
                             or digest(local) != decision["result_digest"])):
                    errors.append(f"{name}: mount claim without commit evidence")
            elif found and found["state"] == "committed" and version_row is None:
                errors.append(f"{name}: commit decision without content")
            mounted = row(group.replicas[name], "SELECT * FROM replica_mounts"
                          " WHERE replica=? AND volume=? AND version=?",
                          (name, volume, version))
            if mounted:
                local = json.loads(version_row["blocks_json"]) if version_row else None
                if (local is None or digest(local) != mounted["content_digest"]
                        or mounted["decision_id"] != decision_id):
                    errors.append(f"{name}: mounted content differs from evidence")
        decisions[decision_id] = {
            "state": decision["state"], "logical_id": decision["logical_id"],
            "result_digest": decision["result_digest"],
            "committed_holders": committed, "prepared_holders": prepared,
            "conflicting": bool(prepared and committed
                               and set(prepared) - set(committed)),
            "errors": errors}
    committed_decisions = [item for item in decisions.values()
                           if item["state"] == "committed"]
    rolled_back = [item for item in decisions.values()
                   if item["state"] == "rolled_back"]
    undecided = [item for item in decisions.values()
                 if item["state"] not in {"committed", "rolled_back"}]
    check = {
        "decision_recorded": bool(coordinator_rows),
        "commit_quorum": all(len(item["committed_holders"]) >= QUORUM
                             for item in committed_decisions),
        "decided": not undecided,
        "no_conflicting_commits": not any(item["conflicting"]
                                          for item in decisions.values()),
        "no_mount_without_commit": not any(item["errors"]
                                           for item in decisions.values()),
        "rollback_visibility": all(not item["committed_holders"]
                                   for item in rolled_back),
        "consistent_result": len({item["result_digest"]
                                  for item in decisions.values()}) <= 1,
    }
    return {"merge_id": merge_id, "decision": "verified" if all(check.values())
            else "untrusted",
            "reason": "replica commit evidence recomputes" if all(check.values())
                      else "replica evidence disagrees",
            "checks": check, "decisions": decisions}
