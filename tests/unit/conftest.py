import json
import os
import random
from pathlib import Path

import pytest
from policy_harness.runtime import IdSource, ManualClock, Stamp

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def contracts():
    return ROOT / "contracts/v1"


@pytest.fixture
def scenarios_dir():
    configured = Path(os.environ.get("PH_SCENARIOS_DIR", "../docs/design/scenarios"))
    path = (ROOT / configured).resolve()
    if not path.is_dir():
        message = f"scenario directory missing: {path}"
        if os.environ.get("PH_REQUIRE_SCENARIOS") == "1":
            pytest.fail(message)
        pytest.skip(message)
    return path


@pytest.fixture
def clock():
    return ManualClock(Stamp(0, "sim"))


@pytest.fixture
def seed(request):
    value = int(os.environ.get("PH_TEST_SEED", "4271"))
    request.node.add_report_section("call", "random seed", str(value))
    return value


@pytest.fixture
def ids(seed):
    return IdSource(seed)


@pytest.fixture
def fault_rng(seed):
    return random.Random(seed)


@pytest.fixture(scope="session")
def operations(contracts):
    from policy_harness.contracts.operations import Operations
    from policy_harness.contracts.registry import ContractRegistry

    return Operations(ContractRegistry.load(contracts))


@pytest.fixture
def example(contracts):

    def load(name):
        return json.loads((contracts / "examples" / f"{name}.json").read_bytes())

    return load


@pytest.fixture
def port():
    from unittest.mock import Mock

    from policy_harness.s1.port import S1Transport

    return Mock(spec=S1Transport)


@pytest.fixture
def rig_factory(contracts, tmp_path, example):
    from types import SimpleNamespace

    from policy_harness.api import CoreAPI
    from policy_harness.authorization import DeploymentAuthorization
    from policy_harness.briefs import BriefScheduler
    from policy_harness.contracts.operations import Operations
    from policy_harness.contracts.registry import ContractRegistry
    from policy_harness.driver import Driver
    from policy_harness.executor import Executor
    from policy_harness.plan import FixedPlanner
    from policy_harness.registry import Registry
    from policy_harness.resolver import Resolver
    from policy_harness.s1.client import CoreExecutionClient
    from policy_harness.store import Store

    from .fakes.monitor import FakeMonitor
    from .fakes.s0 import FakeS0
    from .fakes.s1 import FakeS1
    from .fakes.world import FakeWorld

    bundle = ContractRegistry.load(contracts)
    cards = [
        json.loads(p.read_bytes())
        for p in sorted(Path(__file__).resolve().with_name("cards").glob("*.json"))
    ]
    cards += [example("capability.acquire-object"), example("capability.move-payload")]
    body = example("body-profile.g1-inspire")
    count = 0

    def make(plan_factory, *, principal="user", excluded=()):
        nonlocal count
        count += 1
        clock = ManualClock(Stamp(1_100_000_000, "sim.trial-01"))
        s0 = FakeS0(body, clock)
        world = FakeWorld(s0, cards, example)
        trace = []
        monitor = FakeMonitor(trace)
        provider = FakeS1(s0, world, cards, trace)
        registry = Registry(bundle)
        for c in cards:
            if c["capability_id"] not in excluded:
                registry.register(c)
        grants = DeploymentAuthorization(
            frozenset(
                (
                    principal,
                    body["body_id"],
                    body["profile_revision"],
                    c["schema_digest"],
                )
                for c in cards
                if "unknown_payload" not in c["capability_id"]
            )
        )
        path = tmp_path / f"store-{count}.sqlite"
        store = Store(path, IdSource(1))
        client = CoreExecutionClient(
            Operations(bundle), provider, freeze_mutation=store.freeze_mutation
        )
        executor = Executor(
            store,
            client,
            Resolver(registry, grants, clock),
            BriefScheduler(bundle, monitor, "core", "boot.1"),
            world,
            clock,
        )
        planner = FixedPlanner(plan_factory(cards))
        driver = Driver(executor, planner)
        api = CoreAPI(store)
        intent = {"plan": "primary", "target": "cup.red", "forbidden": ["cup.blue"]}
        task = api.submit_task(principal, "submit", intent).task_id
        return SimpleNamespace(
            clock=clock,
            s0=s0,
            world=world,
            provider=provider,
            monitor=monitor,
            trace=trace,
            registry=registry,
            path=path,
            store=store,
            executor=executor,
            planner=planner,
            driver=driver,
            api=api,
            intent=intent,
            task=task,
            client=client,
            cards=cards,
        )

    return make


@pytest.fixture
def rig(rig_factory):
    from policy_harness.plan import PlanGraph, PlanNode

    return rig_factory(
        lambda cards: {
            "primary": PlanGraph(
                (
                    PlanNode(
                        "find",
                        "sim.locate_candidates",
                        "sim/find@1",
                        {"target_id": "cup.red", "destination_id": "shelf"},
                    ),
                ),
                "find",
                "sim/find@1",
            )
        }
    )


@pytest.fixture
def attach_inbox():
    from policy_harness.inbox import InterruptIngestor

    from .fakes.inputs import FakeAuthoritativeInputs

    def attach(r, inputs=None):
        r.inputs = inputs or FakeAuthoritativeInputs()
        r.inbox = InterruptIngestor(
            r.executor,
            r.inputs,
            "monitor.local",
            {r.s0.source["id"]: r.s0.signer.public_key()},
        )
        return r.inbox

    return attach


@pytest.fixture
def guarded_client(tmp_path):
    from policy_harness.s1.client import CoreExecutionClient
    from policy_harness.store import Store

    store = Store(tmp_path / "client.sqlite", IdSource(1))

    def make(operations, transport, policy=None):
        return CoreExecutionClient(
            operations, transport, policy, freeze_mutation=store.freeze_mutation
        )

    yield make
    store.db.close()
