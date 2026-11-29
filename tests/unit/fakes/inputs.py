class FakeAuthoritativeInputs:
    def __init__(self):
        self.confirmations = {}

    def recover(self, task):
        return self.confirmations.get(task)
