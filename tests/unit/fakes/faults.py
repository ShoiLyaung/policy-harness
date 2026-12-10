from policy_harness.s1.port import RawReply


def lost():
    return RawReply(
        503,
        "application/problem+json",
        b'{"status":503,"reason_code":"ledger/unavailable"}',
    )


class SimulatedCrash(Exception):
    pass
