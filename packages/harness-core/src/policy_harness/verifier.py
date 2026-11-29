from .context import Observation
from .model import Truth, Wire, timestamp
from .runtime import Clock, is_fresh


class Verifier:
    def __init__(self, clock: Clock, max_age_ns: int = 250_000_000) -> None:
        self.clock = clock
        self.max_age_ns = max_age_ns

    def accepted(self, execution: Wire) -> Truth:
        return "TRUE" if execution.get("execution_id") else "UNKNOWN"

    def terminated(self, execution: Wire, joined: bool) -> Truth:
        if "result" not in execution or not joined:
            return "UNKNOWN"
        if execution.get("cancel", {}).get("state") == "ACCEPTED":
            return "UNKNOWN"
        return (
            "TRUE"
            if execution["result"]["evidence"]["controller_summary"]["stable"]
            else "UNKNOWN"
        )

    def applicable(
        self, task: Wire, predicate: str, observation: Observation | None
    ) -> bool:
        return not (
            observation is None
            or observation.revision != task["revision"]
            or observation.target != task["intent"]["target"]
            or not observation.ref
            or not observation.source
            or observation.predicate != predicate
            or not is_fresh(observation.captured, self.max_age_ns, self.clock)
        )

    def effect_holds(
        self, task: Wire, predicate: str, observation: Observation | None
    ) -> Truth:
        if observation is None or not self.applicable(task, predicate, observation):
            return "UNKNOWN"
        return observation.truth

    def intent_satisfied(
        self, task: Wire, predicate: str, observation: Observation | None
    ) -> Truth:
        if observation is None or not self.applicable(task, predicate, observation):
            return "UNKNOWN"
        return observation.truth

    def evaluate(
        self,
        task: Wire,
        predicate: str,
        observation: Observation | None,
        execution: Wire,
        joined: bool,
        subject: Wire,
        identity: str,
    ) -> Wire:
        return self.build_verification(
            task,
            predicate,
            observation,
            subject,
            identity,
            accepted=self.accepted(execution),
            terminated=self.terminated(execution, joined),
        )

    def build_verification(
        self,
        task: Wire,
        predicate: str,
        observation: Observation | None,
        subject: Wire,
        identity: str,
        *,
        accepted: Truth,
        terminated: Truth,
    ) -> Wire:
        checks = {
            "accepted": accepted,
            "terminated": terminated,
            "effect_holds": self.effect_holds(task, predicate, observation),
            "intent_satisfied": self.intent_satisfied(task, predicate, observation),
        }
        verdict = (
            "FAILED"
            if "FALSE" in checks.values()
            else "UNKNOWN"
            if "UNKNOWN" in checks.values()
            else "SUCCESS"
        )
        return {
            "protocol_version": "1.0.0",
            "verification_id": identity,
            "subject_ref": subject,
            "task_id": task["id"],
            "goal_revision": task["revision"],
            "verifier_ref": {"id": "core", "version": "1"},
            "evaluated_at": timestamp(self.clock),
            "checks": checks,
            "verdict": verdict,
            "predicates": [
                {
                    "predicate": {"id": predicate, "args": [task["intent"]["target"]]},
                    "value": checks["effect_holds"],
                    "evidence_refs": [observation.ref]
                    if observation and checks["effect_holds"] != "UNKNOWN"
                    else [],
                }
            ],
        }
