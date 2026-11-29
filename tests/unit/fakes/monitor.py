import json


class FakeMonitor:
    def __init__(self):
        self.messages = []
        self.on_push = None
        self.pending = []
        self.retained = []
        self.sequence = 0
        self.boot = "monitor.1"
        self.retention = 16

    def push(self, message):
        self.messages.append(json.loads(message))
        if self.on_push:
            self.on_push()

    def publish(self, task, message, *, deliver=True):
        self.sequence += 1
        message = {
            **message,
            "producer": {
                "id": "monitor.local",
                "boot_id": self.boot,
                "sequence": self.sequence,
            },
        }
        item = ("monitor.local", task, message)
        self.retained.append(item)
        self.retained = self.retained[-self.retention :]
        if deliver:
            self.pending.append(item)
        return message

    def poll(self):
        return self.pending.pop(0) if self.pending else None

    def replay(self, cursor):
        return [
            item for item in self.retained if item[2]["producer"]["sequence"] > cursor
        ]
