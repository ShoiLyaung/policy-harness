from copy import deepcopy

from policy_harness.canonical import sha256_digest
from policy_harness.context import Context, Observation
from policy_harness.model import timestamp


class FakeWorld:
    def __init__(self, s0, cards, example):
        self.s0, self.clock, self.cards = s0, s0.clock, cards
        inv = example("invocation.pick-red-cup")
        self.entities = {
            e["entity_id"]: e for e in inv["targets"] + inv["forbidden_targets"]
        }
        self.entities["shelf"] = {
            **self.entities["cup.red"],
            "entity_id": "shelf",
            "attributes": {"class": "shelf"},
        }
        self.roles = {"arm": "RA", "hand": "RH", "camera": "E", "support": "L"}
        self.held = None
        self.placed = None
        self.stage = None
        self.arm_region = "home"
        self.support_confirmed = False
        self.path_clear = True
        self.occluded = False
        self.wrong_cup = False
        self.counter = 0

    def snapshot(self, task):
        entities = deepcopy(self.entities)
        for value in entities.values():
            value["observed_at"] = timestamp(self.clock)
        body_ref = self.s0.evidence()["body_ref"]
        qualifications = {}
        for c in self.cards:
            params = {"target_id": task["intent"]["target"]}
            if "destination_id" in c["parameter_schema"]["properties"]:
                params["destination_id"] = "shelf"
            bindings = [
                {
                    "resource_id": self.roles[r["role"]],
                    "access": r["access"],
                    "role": r["role"],
                }
                for r in c["semantics"]["resources"]
                if r["role"] in self.roles
            ]
            for predicate in c["semantics"]["preconditions"]:
                if predicate["id"] == "generic/retention_valid@1" and self.held is None:
                    continue
                if (
                    predicate["id"] == "simulation/empty_hand@1"
                    and self.held is not None
                ):
                    continue
                scope = [body_ref, c["schema_digest"], bindings, params, predicate]
                if predicate["id"] == "generic/contact_evidence_available@2":
                    sensor = next(
                        s
                        for s in self.s0.body["sensors"]
                        if s["sensor_id"] == "right.hand.force"
                    )
                    scope.append([sensor["sensor_id"], sensor["calibration_rev"]])
                key = sha256_digest(scope)
                qualifications[key] = Observation(
                    "qualification." + key,
                    "sim.qualifier",
                    self.clock.now(),
                    params["target_id"],
                    task["revision"],
                    key,
                    "TRUE",
                )
        return Context(
            self.s0.body,
            self.s0.evidence(),
            self.roles,
            entities,
            qualifications,
            dict(self.s0.tokens),
        )

    def controller_record(self, ref):
        return self.s0.records.get(ref)

    def apply(self, inv):
        action = inv["capability_ref"]["capability_id"].split(".")[-1]
        target = inv["params"]["target_id"]
        if action == "acquire_object":
            self.held = "cup.blue" if self.wrong_cup else target
        elif action == "move_unloaded":
            self.arm_region = "clear" if self.placed else "pregrasp"
        elif action == "move_payload":
            self.arm_region = "shelf"
        elif action == "stage_for_next_use":
            self.support_confirmed = (
                self.arm_region == "shelf" and self.held is not None
            )
        elif action == "release_to_support" and self.support_confirmed:
            self.placed, self.held = self.held, None
        self.stage = action

    def observe(self, task, predicate):
        target = task["intent"]["target"]
        name = predicate.split("/")[1].split("@")[0]
        actual = target
        if name in ("acquire", "new", "carry", "stage", "blue_carry", "blue_stage"):
            actual = self.held
        if name in ("release", "withdraw", "blue_release", "task_goal"):
            actual = self.placed if self.held is None else None
        if name == "holding" and self.held is None:
            actual = None
        if name == "empty_path_clear" and (
            self.held is not None or not self.path_clear
        ):
            actual = None
        if name == "withdraw" and self.arm_region != "clear":
            actual = None
        if (
            name in ("stage", "blue_stage", "release", "blue_release", "task_goal")
            and not self.support_confirmed
        ):
            actual = None
        if name in ("carry", "blue_carry") and self.arm_region != "shelf":
            actual = None
        self.counter += 1
        return Observation(
            f"vision.{self.counter}",
            "independent.camera",
            self.clock.now(),
            target,
            task["revision"],
            predicate,
            "UNKNOWN" if self.occluded else "TRUE" if actual == target else "FALSE",
        )
