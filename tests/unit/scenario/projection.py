from collections import defaultdict


def project(trace, kinds):
    records = defaultdict(list)
    for entry in trace:
        if entry["kind"] in kinds:
            records[kinds[entry["kind"]]].append((entry["seq"], entry["data"]))
    return records
