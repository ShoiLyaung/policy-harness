import json

from .model import Wire
from .store import Store


def events(store: Store, task: str, after: int) -> list[Wire]:
    return [
        {"cursor": r[0], "kind": r[1], "data": json.loads(r[2])}
        for r in store.db.execute(
            "SELECT offset,kind,data FROM task_events WHERE task=? AND offset>? ORDER BY offset",
            (task, after),
        )
    ]
