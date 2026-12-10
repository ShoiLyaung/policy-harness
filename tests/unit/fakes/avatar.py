import json
from pathlib import Path

from policy_harness.binding import StaticProfile, StaticProfiles
from policy_harness.context import Context, Measurement
from policy_harness.model import stamp
from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode

from .rig import Rig
from .s0 import FakeS0
from .s1 import FakeS1


class SessionAuthority(FakeS0):
    def reconnect(self):
        self.controller_epoch += 1

    def stop(self):
        self.protection_epoch += 1


class InventoryWorld:
    def __init__(self, authority, clock):
        self.s0, self.clock = authority, clock
        self.reads = 0
        self.items = set()
        self.roles = {"inventory": "bag", "hand": "hands"}
        self.changes = {}

    def context(self, body, task, revision, intent):
        entity = {
            "entity_id": "coin",
            "scene_id": "room",
            "attributes": {},
            "source": {"id": "session", "boot_id": "connection"},
            "observed_at": stamp(self.clock.now()),
            "grounding": {
                "point_2d": {"value": [1, 2], "frame_id": "avatar/view", "units": "px"}
            },
        }
        return Context(
            self.s0.profile,
            self.s0.snapshot(),
            self.roles,
            {"coin": entity},
            {},
            {},
            ("inventory.read",),
        )

    def effect(self, inv):
        self.items.add(inv["params"]["target_id"])

    def measure(self, task, revision, predicate, params):
        self.reads += 1
        facts = {
            "core/intent_matches@1": self.items <= {params.get("target_id")},
            "avatar/collected@1": params.get("target_id") in self.items,
        }
        truth = "UNKNOWN"
        if predicate in facts:
            truth = "TRUE" if facts[predicate] else "FALSE"
        return Measurement(
            f"inventory.read.{self.reads}",
            "session.inventory",
            self.clock.now(),
            "avatar/inventory",
            "count",
            truth,
        )


class AvatarRig(Rig):
    def configure_trial(self, contracts):
        self.embodiment_namespaces = {"session@1": frozenset({"avatar"})}
        profile = {
            "protocol_version": "1.0.0",
            "body_id": "player",
            "profile_revision": "1",
            "embodiment_profiles": ["session@1"],
            "resources": [
                {"resource_id": rid, "kind": "avatar/" + kind, "axes": []}
                for rid, kind in (
                    ("movement", "locomotion"),
                    ("hands", "hands"),
                    ("bag", "inventory"),
                )
            ],
            "compatible_combinations": [],
            "sensors": [
                {
                    "sensor_id": "inventory.read",
                    "resource_id": "bag",
                    "information": ["avatar/items"],
                    "available": True,
                    "calibration_rev": "identity@1",
                }
            ],
            "s0_profiles": [
                {
                    "profile_id": "session",
                    "mode_class": "connected",
                    "scope_kinds": ["avatar/hands"],
                    "params_schema": {},
                    "allowed_verbs": ["STOP"],
                }
            ],
            "limits": {
                "max_mode_duration_ms": 1000,
                "max_apply_within_ms": 1,
                "constraints": {},
            },
        }
        self.s0 = SessionAuthority(profile, self.clock)
        self.world = InventoryWorld(self.s0, self.clock)
        path = Path(__file__).resolve().parents[1] / "cards/virtual/collect.json"
        card = json.loads(path.read_bytes())
        self.cards = {card["capability_id"]: card}
        self.s1 = FakeS1(self.s0, self.world, self.cards, self.clock)
        node = PlanNode(
            "collect",
            card["capability_id"],
            {"target_id": "coin"},
            "avatar/collected@1",
        )
        graph = PlanGraph((node,), node.id)
        self.planner = FixedPlanner({1: graph, 2: graph})
        self.intent = {
            "predicate": node.effect,
            "target_id": "coin",
            "forbidden_targets": [],
        }

    def configure_static(self):
        card = self.cards["avatar.collect"]
        profile = StaticProfile(
            **self.s0.body_ref,
            card=card,
            card_digest=card["schema_digest"],
            roles=self.world.roles,
        )
        self.settings.options.provide(StaticProfiles, (profile,))
