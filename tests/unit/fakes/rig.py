import json
from copy import deepcopy
from pathlib import Path

from policy_harness.api import CoreAPI
from policy_harness.authorization import DeploymentAuthorization
from policy_harness.briefs import BriefScheduler
from policy_harness.budgets import DeploymentPolicy
from policy_harness.canonical import sha256_digest
from policy_harness.contracts.operations import Operations
from policy_harness.contracts.registry import ContractRegistry
from policy_harness.driver import Driver
from policy_harness.executor import Executor
from policy_harness.inbox import Inbox
from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode
from policy_harness.recovery import AttestationVerifier
from policy_harness.registry import Registry
from policy_harness.resolver import Resolver
from policy_harness.s1.client import CoreExecutionClient
from policy_harness.store import Store

from .inputs import FakeAuthoritativeInputs
from .monitor import FakeMonitor
from .s0 import FakeS0
from .s1 import FakeS1
from .world import FakeWorld


class Rig:
    def __init__(self, path, contracts, clock, ids):
        self.path, self.clock, self.ids = path, clock, ids
        self.contracts = ContractRegistry.load(contracts)
        self.ops = Operations(self.contracts)

        def sample(name):
            return json.loads((contracts / "examples" / (name + ".json")).read_bytes())

        cards = [sample("capability.acquire-object"), sample("capability.move-payload")]
        cards.extend(
            json.loads(f.read_bytes())
            for f in sorted(
                Path(__file__).resolve().parents[1].joinpath("cards").glob("*.json")
            )
        )
        self.cards = {c["capability_id"]: c for c in cards}
        profile = sample("body-profile.g1-inspire")
        self.s0 = FakeS0(profile, clock)
        iv = sample("invocation.pick-red-cup")
        shelf = deepcopy(iv["targets"][0])
        shelf["entity_id"] = "shelf"
        self.world = FakeWorld(
            self.s0, clock, [*iv["targets"], *iv["forbidden_targets"], shelf]
        )
        self.s1 = FakeS1(self.s0, self.world, self.cards, clock)
        self.world.changes = {}
        self.monitor = FakeMonitor()
        self.inputs = FakeAuthoritativeInputs()
        needs = [n for c in cards for n in c["monitoring_requirements"]["needs"]]
        self.auth = DeploymentAuthorization(
            frozenset(
                (profile["body_id"], profile["profile_revision"], c["schema_digest"])
                for c in cards
                if "unknown_payload" not in c["capability_id"]
            ),
            frozenset(n["kind_id"] for n in needs),
            frozenset(
                b["value"]
                for n in needs
                for b in n["argument_bindings"]
                if b["argument"].endswith("policy_ref")
            ),
        )
        node = PlanNode(
            "pick", "tvla.acquire_object", {"target_id": "cup.red"}, "sim/held@1"
        )
        self.planner = FixedPlanner({1: PlanGraph((node,), "pick")})
        self.intent = {
            "target_id": "cup.red",
            "forbidden_targets": ["cup.blue"],
            "predicate": "sim/held@1",
        }
        self.kind_template = sample("clause-kind.motion-envelope")
        self.connect()

    def connect(self):
        self.store = Store.open(self.path, self.ids)
        self.client = CoreExecutionClient(
            self.ops, self.s1, freeze_mutation=self.store.freeze_mutation
        )
        self.registry = Registry(self.contracts)
        assert self.registry.refresh(self.client)
        for kind in self.auth.clause_kinds:
            name = kind.split("/")[1].split("@")[0]
            artifact = {"simulation_rule": kind, "version": 1}
            self.registry.register_kind(
                {
                    **self.kind_template,
                    "kind_id": kind,
                    "argument_schema_ref": "monitoring-clause-kinds.schema.json#/$defs/"
                    + name,
                    "evaluator_ref": {
                        "revision": "sim.1",
                        "digest": sha256_digest(artifact),
                    },
                },
                artifact,
            )
        self.resolver = Resolver(self.registry, self.auth, self.clock)
        self.briefs = BriefScheduler(
            self.store, self.contracts, self.monitor, self.clock, 2_000_000, 8_000_000
        )
        self.executor = Executor(
            self.store, self.resolver, self.briefs, self.client, self.world, self.clock
        )
        self.driver = Driver(self.executor, self.planner, self.s0)
        self.driver.recovery.attest = AttestationVerifier(
            {(self.s0.body_ref["body_id"], "s0.local"): self.s0.signer.public_key()}
        )
        self.inbox = Inbox(
            self.store,
            self.contracts,
            self.monitor,
            self.inputs,
            {"monitor.local": "MONITOR", "s0.local": "S0"},
            baseline_rules=frozenset({"baseline/fall@1"}),
        )
        for stream in (("monitor.local", self.monitor.boot), ("s0.local", "ctrl.1")):
            if not self.store.one(
                "SELECT 1 FROM producer_cursors WHERE producer=? AND boot=?", stream
            ):
                self.inbox.register_stream(*stream, baseline=0)
        self.driver.inbox = self.inbox
        self.driver.budgets.policy = DeploymentPolicy(
            {c["schema_digest"]: "sim.rearm" for c in self.cards.values()},
            {"sim.rearm": 1},
            self.world.changes.get,
        )
        self.api = CoreAPI(self.store, contracts=self.contracts)

    def start(self):
        self.driver.planner = self.planner
        self.task = self.api.submit_task(
            "operator", "request", self.intent, body=self.s0.body_ref["body_id"]
        ).task_id
        return self.task

    def start_frozen(self):
        self.start()
        self.until(
            lambda: self.store.one("SELECT 1 FROM attempts WHERE state='FROZEN'")
        )
        return self.store.one("SELECT * FROM attempts WHERE state='FROZEN'")

    def until(self, predicate, limit=500):
        for _ in range(limit):
            if predicate():
                return
            if not self.driver.step():
                self.clock.advance(2_000_000)
        raise AssertionError(
            (
                self.api.query_task("operator", self.task),
                self.store.rows("SELECT state,view FROM attempts"),
            )
        )

    def restart(self):
        self.store.close()
        self.connect()
