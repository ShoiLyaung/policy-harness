import json


class FakeMonitor:
    def __init__(self, trace):
        self.trace = trace
        self.messages = []
        self.applied_controls = set()
        self.protection_requests = []

    def push(self, message):
        doc = json.loads(message)
        self.messages.append(doc)
        if "message_id" not in doc or doc["message_id"] not in self.applied_controls:
            self.receive(doc)
            if "operation" in doc:
                self.applied_controls.add(doc["message_id"])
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

    def reboot(self, clock, error_bound_ns=0):
        self.start_stream(boot="monitor.next")
        self.boot_time = clock.now().t
        self.clock_error_ns = error_bound_ns
        self.offline_audit = []

    def receive(self, doc):
        if hasattr(self, "boot_time") and "sent_at" in doc:
            if doc["sent_at"]["t"] < self.boot_time - self.clock_error_ns:
                self.offline_audit.append(("old_snapshot", doc["brief_id"]))
            else:
                self.offline_audit.append(("fresh_snapshot", doc["brief_id"]))
