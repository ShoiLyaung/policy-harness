from policy_harness.s1.port import RawReply


def lost():
    return RawReply(
        503, "application/problem+json", b'{"reason_code":"transport/unavailable"}'
    )


class SimulatedCrash(Exception):
    pass
