import json
from typing import Protocol

from ...kernel import Services
from ...model import Document

__all__ = ["InputSource", "Replay"]


class InputSource(Protocol):
    def poll(self) -> tuple[str, str, Document] | None: ...


class Replay:
    def __init__(
        self,
        services: Services,
        source: InputSource,
        identities: dict[str, str],
    ) -> None:
        self.observing = False
        self.store = services.store
        self.contracts = services.ports.contracts
        self.source = source
        self.identities = dict(identities)

    def drain(self) -> bool:
        with self.store.transaction() as tx:
            row = tx.one(
                "SELECT i.* FROM inbox i JOIN producer_cursors c USING(producer,boot) "
                "WHERE i.processed=0 AND i.seq=c.seq+1 ORDER BY i.rowid LIMIT 1"
            )
            if row is None:
                return False
            seen_id = tx.one(
                "SELECT 1 FROM inbox WHERE task=? AND producer=? AND kind=? AND uid=? AND processed=1",
                (row["task"], row["producer"], row["kind"], row["uid"]),
            )
            if not seen_id:
                tx.event(row["task"], "observation", json.loads(row["payload"]))
            key = (row["producer"], row["boot"])
            tx.db.execute(
                "UPDATE inbox SET processed=1 WHERE producer=? AND boot=? AND seq=?",
                (*key, row["seq"]),
            )
            tx.db.execute(
                "UPDATE producer_cursors SET seq=? WHERE producer=? AND boot=?",
                (row["seq"], *key),
            )
        return True
