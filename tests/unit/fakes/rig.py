import json
from copy import deepcopy
from dataclasses import dataclass, replace
from importlib import import_module
from pathlib import Path
from pkgutil import iter_modules

from policy_harness.binding import StaticProfile, StaticProfiles
from policy_harness.canonical import schema_digest
from policy_harness.contracts.registry import ContractRegistry
from policy_harness.harness import Harness, discover
from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode
from policy_harness.ports import Ports
from policy_harness.runtime import Settings, Slots

from . import modules as plugin_package
from .inputs import FakeAuthoritativeInputs
from .monitor import FakeMonitor
from .s0 import FakeS0
from .s1 import FakeS1
from .world import FakeWorld


@dataclass
class Builder:
    rig: object
    settings: Settings
    modules: frozenset[str]
    bindings: Slots


class PlannerPort:
    def __init__(self, rig):
        self.rig = rig
        self.owners = {}

    def request(self, snapshot):
        planner = self.rig.planner
        ticket = planner.request(snapshot)
        self.owners[ticket] = planner
        return ticket

    def poll(self, ticket):
        result = self.owners[ticket].poll(ticket)
        if result is not None:
            del self.owners[ticket]
        return result


class Rig:
    def __init__(
        self,
        path,
        contracts,
        clock,
        ids,
        modules=None,
        *,
        original_pick=False,
        config=None,
    ):
        self.path, self.clock, self.ids = path, clock, ids
        self.contracts = ContractRegistry.load(contracts)
        self.modules = modules
        self.config = config or Settings()
        self.original_pick = original_pick

        self.monitor = FakeMonitor()
        self.inputs = FakeAuthoritativeInputs()
        self.kind_template = json.loads(
            (contracts / "examples/clause-kind.motion-envelope.json").read_bytes()
        )
        self.configure_trial(contracts)
        self.connect()

    def configure_trial(self, contracts):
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
        self.s0 = FakeS0(profile, self.clock)
        iv = sample("invocation.pick-red-cup")
        shelf = deepcopy(iv["targets"][0])
        shelf["entity_id"] = "shelf"
        self.world = FakeWorld(
            self.s0, self.clock, [*iv["targets"], *iv["forbidden_targets"], shelf]
        )
        self.s1 = FakeS1(self.s0, self.world, self.cards, self.clock)
        self.world.changes = {}
        node = PlanNode(
            "pick", "tvla.acquire_object", {"target_id": "cup.red"}, "sim/held@1"
        )
        self.planner = FixedPlanner({1: PlanGraph((node,), "pick")})
        self.intent = {
            "target_id": "cup.red",
            "forbidden_targets": ["cup.blue"],
            "predicate": "sim/held@1",
        }

    def connect(self):
        if self.modules is None:
            modules = discover()
        else:
            selected = (
                import_module(f"policy_harness.modules.{m}").module()
                if isinstance(m, str)
                else m
                for m in self.modules
            )
            modules = tuple(sorted(selected, key=lambda m: (m.priority, m.name)))
        installed = {p.name for p in iter_modules(plugin_package.__path__)}
        plugins = [
            import_module(f"{plugin_package.__name__}.{m.name}").plugin()
            for m in modules
            if m.name in installed
        ]
        self.settings = replace(self.config, options=Slots(self.config.options))
        builder = Builder(
            self, self.settings, frozenset(m.name for m in modules), Slots()
        )
        if not any(getattr(plugin, "dynamic_binding", False) for plugin in plugins):
            self.configure_static()
        for plugin in plugins:
            plugin.configure(builder)
        ports = Ports(
            PlannerPort(self),
            self.world,
            self.s0,
            self.s1,
            self.clock,
            self.contracts,
        )
        self.harness = Harness.open(
            self.path,
            ports,
            ids=self.ids,
            modules=modules,
            config=self.settings,
            bindings=builder.bindings,
        )
        self.driver, self.store, self.api = (
            self.harness.driver,
            self.harness.store,
            self.harness.api,
        )
        services = self.harness.services
        self.dispatch, self.client, self.ops = (
            services.dispatch,
            services.client,
            services.client.operations,
        )
        self.faults, self.lanes = services.faults, self.driver.kernel
        self.planning, self.verifier = self.driver, self.driver.verifier
        for plugin in plugins:
            plugin.connected(self, services.bindings)

    def configure_static(self):
        profiles = []
        for name, effect in (
            ("tvla.acquire_object", "sim/held@1"),
            ("sim.locate_candidates", "sim/located@1"),
        ):
            if name not in self.cards:
                continue
            card = deepcopy(self.cards[name])
            card["capability_revision"] = "simulation.static.1"
            card["monitoring_requirements"] = {"needs": []}
            card["semantics"]["preconditions"] = [
                {"id": "generic/identified@1", "args": []}
            ]
            card["semantics"]["effects"][0]["predicate"]["id"] = effect
            card["schema_digest"] = schema_digest(card)
            self.cards[name] = card
            profiles.append(
                StaticProfile(
                    **self.s0.body_ref,
                    card=card,
                    card_digest=card["schema_digest"],
                    roles=dict(self.world.roles),
                )
            )
        self.settings.options.provide(StaticProfiles, tuple(profiles))

    def start(self):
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
