def records(events, kind):
    return [event["data"] for event in events if event["kind"] == kind]
