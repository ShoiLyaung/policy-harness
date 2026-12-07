class FakeAuthoritativeInputs:
    def __init__(self):
        self.records = {}

    def recover(self, task, principal, revision, refs):
        record = self.records.get((task, principal, revision))
        if record and (not refs or record.observation in refs):
            return record
        return None
