def vector(case, name):
    return next(v for v in case["test_vectors"] if v["when"] == name)
