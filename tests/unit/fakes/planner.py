from threading import Event


class StalledPlanner:
    def __init__(self, graph):
        self.entered, self.release = Event(), Event()
        self.graph = graph

    def __call__(self, snapshot):
        self.entered.set()
        if not self.release.wait(15):
            raise AssertionError("stalled planner test timed out")
        return self.graph
