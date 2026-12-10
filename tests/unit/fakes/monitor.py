import json


class FakeMonitor:
    def __init__(self):
        self.messages = []
        self.protection_requests = []
        self.on_push = None
        self.pending = []
        self.retained = []
        self.sequence = 0
        self.boot = "monitor.1"
        self.retention = 16

    def push(self, message):
        self.messages.append(json.loads(message))
        if hasattr(self, "boot_time"):
            self.receive_local(message)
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

    def poll_interrupt(self):
        for index, (_, _, message) in enumerate(self.pending):
            if "observation_id" not in message:
                return self.pending.pop(index)
        return None

    def replay(self, cursor):
        return [
            item for item in self.retained if item[2]["producer"]["sequence"] > cursor
        ]

    def interrupt(self, task, event, s0, *, receipt_first):
        self.protection_requests.append(
            {
                "event_ref": event["event_id"],
                "protection_id": event["protection_ref"],
                "level": "SOFT_HOLD",
            }
        )
        receipt = s0.protect(event)
        message = self.publish(task, event, deliver=False)
        items = [("monitor.local", task, message), ("s0.local", task, receipt)]
        self.pending.extend(reversed(items) if receipt_first else items)
        return receipt

    def reboot(self, time_ns):
        self.boot = "monitor." + str(time_ns)
        self.sequence = 0
        self.retained.clear()
        self.watermark = None
        self.boot_time = time_ns
        self.local_audit = {"drop": [], "fresh": []}

    def receive_local(self, message):
        m = json.loads(message)
        if m.get("operation"):
            return
        if int(m["sent_at"]["t"]) < self.boot_time:
            self.local_audit["drop"].append((m["producer"]["sequence"], m))
        else:
            self.local_audit["fresh"].append((m["producer"]["sequence"], m))
