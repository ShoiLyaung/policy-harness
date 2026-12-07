import json

from .model import Document
from .store import Store


def trace(store: Store, task: str) -> list[Document]:
    return [
        {"seq": r["seq"], "kind": r["kind"], "data": json.loads(r["payload"])}
        for r in store.rows("SELECT * FROM trace WHERE task=? ORDER BY seq", (task,))
    ]
