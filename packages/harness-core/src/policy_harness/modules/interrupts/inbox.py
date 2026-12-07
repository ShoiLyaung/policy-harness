import json

from ...canonical import jcs_bytes
from ...contracts.errors import LocalContractError
from ...kernel import Turn
from ...model import Document
from .replay import Replay


class Inbox(Replay):
    def register_stream(self, producer: str, boot: str, baseline: int) -> None:
        """Set the last consumed sequence of an explicitly negotiated new segment."""
        if producer not in self.identities or baseline < -1:
            raise ValueError("invalid publisher or cursor")
        with self.store.transaction() as tx:
            prior = self.store.one(
                "SELECT seq FROM producer_cursors WHERE producer=? AND boot=?",
                (producer, boot),
            )
            if prior and prior[0] != baseline:
                raise ValueError("cannot replace an existing cursor")
            tx.db.execute(
                "INSERT OR IGNORE INTO producer_cursors VALUES(?,?,?)",
                (producer, boot, baseline),
            )

    def ingress(self, turn: Turn) -> bool:
        # Give the first arrival an ingress turn, then yield after each batch.
        ordinary = False
        for _ in range(32):
            delivery = self.source.poll()
            if delivery is None:
                if self.drain():
                    return True
                if ordinary:
                    turn.ingress_yields = True
                else:
                    self.observing = False
                return ordinary
            self.ingest(*delivery)
            ordinary = True
            if not self.observing:
                self.observing = True
                return True
        turn.ingress_yields = True
        return True

    def step(self) -> bool:
        delivery = self.source.poll()
        if delivery:
            self.ingest(*delivery)
            return True
        return self.drain()

    def ingest(self, identity: str, task: str, message: Document) -> None:
        role = self.identities.get(identity)
        producer = message["producer"]
        if producer["id"] != identity or role != "MONITOR":
            raise PermissionError("untrusted stream producer")
        if "observation_id" not in message:
            raise PermissionError("producer cannot issue this message")
        kind, uid = "observation", message["observation_id"]
        self.contracts.validate("./schemas/observation.schema.json", message)
        p, b, n = identity, producer["boot_id"], producer["sequence"]
        t = self.store.one("SELECT * FROM tasks WHERE task=?", (task,))
        if not t:
            raise PermissionError("message outside task scope")
        payload = jcs_bytes(message)
        with self.store.transaction() as tx:
            prior = self.store.one(
                "SELECT task,payload FROM inbox WHERE producer=? AND boot=? AND seq=?",
                (p, b, n),
            )
            if prior:
                if prior["task"] != task or prior["payload"] != payload:
                    raise LocalContractError("conflicting producer sequence")
                return
            if n == 0:
                tx.db.execute(
                    "INSERT OR IGNORE INTO producer_cursors VALUES(?,?,-1)", (p, b)
                )
            duplicate = self.store.one(
                "SELECT task,payload FROM inbox WHERE producer=? AND kind=? AND uid=?",
                (p, kind, uid),
            )
            if duplicate:
                original = json.loads(duplicate["payload"])
                if duplicate["task"] != task or {
                    k: v for k, v in original.items() if k != "producer"
                } != {k: v for k, v in message.items() if k != "producer"}:
                    raise LocalContractError("conflicting stream message ID")
            tx.db.execute(
                "INSERT INTO inbox VALUES(?,?,?,?,?,?,?,0)",
                (p, b, n, task, kind, uid, payload),
            )
        self.drain()
