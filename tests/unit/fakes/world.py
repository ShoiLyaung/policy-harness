from copy import deepcopy

from policy_harness.context import Context, Measurement
from policy_harness.model import stamp


class FakeWorld:
    def __init__(self, s0, clock, entities):
        self.s0, self.clock = s0, clock
        self.entities = {x["entity_id"]: x for x in entities}
        self.roles = {
            "camera": "E",
            "arm": "RA",
            "hand": "RH",
            "support": "L",
            "waist": "W",
        }
        self.held, self.location, self.pose = None, {}, None
        self.occluded = False
        self.observed = 0
        self.retry_allowed = False
        self.path_clear = True

    def bind_additional_camera(self, rid):
        profile = self.s0.profile
        source = self.roles["camera"]
        resource = next(r for r in profile["resources"] if r["resource_id"] == source)
        profile["resources"].append({**deepcopy(resource), "resource_id": rid})
        profile["sensors"].append(
            {
                "sensor_id": rid + ".vision",
                "resource_id": rid,
                "information": ["POSE", "VISUAL_SEMANTIC"],
                "available": True,
            }
        )
        self.roles["camera"] = rid

    def fact(self, value):
        self.observed += 1
        return Measurement(
            f"obs.{self.observed}", "camera.sim", self.clock.now(), "table", "m", value
        )

    def context(self, body, task, revision, intent):
        entities = deepcopy(self.entities)
        for e in entities.values():
            e["observed_at"] = stamp(self.clock.now())
        proofs = {
            p: self.fact("TRUE" if ok else "FALSE")
            for p, ok in {
                "generic/identified@1": True,
                "core/path_clear@1": self.path_clear,
                "generic/reachable@1": True,
                "generic/retention_valid@1": self.held is not None,
                "simulation/empty_hand@1": self.held is None,
            }.items()
        }
        return Context(
            self.s0.profile,
            self.s0.snapshot(),
            self.roles,
            entities,
            dict(self.s0.tokens),
            proofs,
            ("scene.current",),
        )

    def effect(self, inv):
        name = inv["capability_ref"]["capability_id"].split(".")[-1]
        target = inv["params"]["target_id"]
        if name == "acquire_object":
            self.held = target
        elif name == "move_payload":
            self.location[target] = "near_shelf"
        elif name == "stage_for_next_use":
            self.pose = "staged"
        elif name == "release_to_support":
            self.held = None
            self.location[target] = "shelf"
        elif name == "move_unloaded":
            self.pose = "clear"

    def measure(self, task, revision, predicate, params):
        target = params.get("target_id")
        if self.occluded:
            return self.fact("UNKNOWN")
        observed = {
            "core/retry_permitted@1": self.retry_allowed,
            "core/empty_hand@1": self.held is None,
            "core/holding@1": self.held is not None,
            "core/path_clear@1": self.held is None,
            "sim/located@1": target in self.entities,
            "sim/clear@1": self.held is None and self.pose == "clear",
            "sim/held@1": self.held == target,
            "sim/carried@1": self.held == target
            and self.location.get(target) == "near_shelf",
            "sim/staged@1": self.pose == "staged" and self.held == target,
            "sim/supported@1": self.location.get(target) == "shelf"
            and self.held is None,
            "core/intent_matches@1": self.held in (target, None),
        }
        if predicate not in observed:
            return self.fact("UNKNOWN")
        return self.fact("TRUE" if observed[predicate] else "FALSE")
