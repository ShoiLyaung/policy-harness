import json


class FakeMonitor:
    def __init__(self, trace):
        self.trace = trace
        self.messages = []

    def push(self, message):
        doc = json.loads(message)
        self.messages.append(doc)
        self.trace.append(
            (doc.get("operation", "BRIEF"), doc["phase"]["invocation_id"])
        )
