import json


class FakeMonitor:
    def __init__(self):
        self.messages = []
        self.on_push = None

    def push(self, message):
        self.messages.append(json.loads(message))
        if self.on_push:
            self.on_push()
