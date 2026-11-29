from concurrent.futures import Future


class StalledPlanner:
    def __init__(self):
        self.ticket = Future()

    def request(self, snapshot):
        return self.ticket
