import json


class FakeMonitor:
    def __init__(self, trace):
        self.trace = trace
        self.messages = []
        self.protection_requests = []

    def push(self, message):
        doc = json.loads(message)
        self.messages.append(doc)
        self.trace.append(
            (doc.get("operation", "BRIEF"), doc["phase"]["invocation_id"])
        )

    def start_stream(
        self, producer="monitor.local", boot="monitor.01", sequence=0, retention=8
    ):
        self.producer, self.boot, self.sequence, self.retention = (
            producer,
            boot,
            sequence,
            retention,
        )
        self.retained = []

    def publish(self, doc):
        self.sequence += 1
        doc = {
            **doc,
            "producer": {
                "id": self.producer,
                "boot_id": self.boot,
                "sequence": self.sequence,
            },
        }
        self.retained.append(doc)
        self.retained = self.retained[-self.retention :]
        return doc

    def replay(self, after):
        return [doc for doc in self.retained if doc["producer"]["sequence"] > after]

    def request_hold(self, event):
        req = {
            "protection_id": event["protection_ref"],
            "event_ref": event["event_id"],
            "scope": event["scope"],
            "level": "SOFT_HOLD",
        }
        self.protection_requests.append(req)
        return req
