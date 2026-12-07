from .context import Measurement, Truth
from .model import Document, stamp
from .runtime import Clock


class Verifier:
    def __init__(self, clock: Clock, age_ms: int = 250) -> None:
        self.clock, self.age_ms = clock, age_ms

    def accepted(self, status: str | None) -> Truth:
        if status == "ADMITTED":
            return "TRUE"
        return "FALSE" if status == "REJECTED" else "UNKNOWN"

    def terminated(self, execution: Document | None, joined: bool) -> Truth:
        if (
            execution is None
            or not joined
            or not execution.get("result")
            or execution["cancel"]["state"] == "ACCEPTED"
        ):
            return "UNKNOWN"
        return (
            "TRUE"
            if execution["result"]["evidence"]["controller_summary"]["stable"]
            else "UNKNOWN"
        )

    def effect_holds(self, measurement: Measurement) -> Truth:
        return (
            measurement.value
            if measurement.usable(self.clock, self.age_ms)
            else "UNKNOWN"
        )

    def intent_satisfied(self, current: bool, measurement: Measurement) -> Truth:
        return self.effect_holds(measurement) if current else "UNKNOWN"

    def checks(
        self,
        admission: str | None,
        execution: Document | None,
        joined: bool,
        current: bool,
        effect: Measurement,
        intent: Measurement,
    ) -> dict[str, Truth]:
        return {
            "accepted": self.accepted(admission),
            "terminated": self.terminated(execution, joined),
            "effect_holds": self.effect_holds(effect),
            "intent_satisfied": self.intent_satisfied(current, intent),
        }

    def evaluate(
        self,
        *,
        vid: str,
        subject: Document,
        task: str,
        revision: int,
        current: bool,
        admission: str | None,
        execution: Document | None,
        joined: bool,
        predicate: str,
        effect: Measurement,
        intent: Measurement,
        supersedes: str | None = None,
    ) -> Document:
        checks = self.checks(admission, execution, joined, current, effect, intent)
        verdict = (
            "FAILED"
            if "FALSE" in checks.values()
            else ("UNKNOWN" if "UNKNOWN" in checks.values() else "SUCCESS")
        )
        value: Document = {
            "protocol_version": "1.0.0",
            "verification_id": vid,
            "subject_ref": subject,
            "task_id": task,
            "goal_revision": revision,
            "verifier_ref": {"id": "core.effects", "version": "1"},
            "evaluated_at": stamp(self.clock.now()),
            "checks": checks,
            "predicates": [
                {
                    "predicate": {"id": predicate, "args": []},
                    "value": checks["effect_holds"],
                    "evidence_refs": list(
                        dict.fromkeys(
                            m.id
                            for m in (effect, intent)
                            if m.usable(self.clock, self.age_ms)
                        )
                    )
                    if checks["effect_holds"] != "UNKNOWN"
                    else [],
                }
            ],
            "verdict": verdict,
        }
        if supersedes:
            value["supersedes"] = supersedes
        return value
