from __future__ import annotations

import pkgutil
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path

from .api import CoreAPI
from .binding import StaticBinding, StaticClosure, StaticProfiles
from .contracts.operations import Operations
from .driver import Driver
from .executor import Executor
from .kernel import (
    Assembly,
    Binding,
    GuardSpec,
    HarnessModule,
    Kernel,
    LaneSpec,
    Replan,
    Services,
)
from .ports import CandidateCapabilities, CapabilityCatalog, Ports
from .replan import Planning
from .runtime import IdSource, Settings, Slots
from .s1.client import CoreExecutionClient
from .store.schema import core_schema
from .store.sqlite import Store


def discover(package: str = "policy_harness.modules") -> tuple[HarnessModule, ...]:
    root = import_module(package)
    found = [
        import_module(f"{package}.{item.name}").module()
        for item in pkgutil.iter_modules(root.__path__)
        if not item.name.startswith("_")
    ]
    return tuple(sorted(found, key=lambda m: (m.priority, m.name)))


def passive_assembly() -> Assembly:
    return Assembly(discover(), core_schema())


@dataclass
class Harness:
    api: CoreAPI
    store: Store
    driver: Driver
    services: Services
    path: Path

    @classmethod
    def open(
        cls,
        path: Path,
        ports: Ports,
        *,
        ids: IdSource | None = None,
        modules: Sequence[HarnessModule] | None = None,
        config: Settings | None = None,
        bindings: Slots | None = None,
    ) -> Harness:
        settings = config or Settings()
        parts = discover() if modules is None else modules
        assembly = Assembly(parts, core_schema())
        assembly.now = lambda: ports.clock.now().t
        store = Store.connect(
            path, ids or IdSource(settings.seed), assembly, active=True
        )
        try:
            client = CoreExecutionClient(
                Operations(ports.contracts),
                ports.transport,
                freeze_mutation=store.freeze_mutation,
            )
            services = Services(store, ports, client, settings, bindings)
            planning = Planning(services)
            services.bindings.provide(Replan, planning.replan)
            default = StaticBinding(
                ports,
                settings.options.get(StaticProfiles, ()),
                settings.options.get(StaticClosure, {}),
                settings.age_ms,
            )
            executor = Executor(services, default)
            services.dispatch = executor
            registrar = assembly.registrar
            for module in assembly.modules:
                if module.bind is not None:
                    module.bind(services, registrar)
            executor.binding = services.bindings.get(Binding, default)
            if (
                isinstance(executor.binding, CapabilityCatalog)
                and CandidateCapabilities.key not in registrar.providers
            ):
                catalog = executor.binding
                registrar.query(
                    CandidateCapabilities, lambda db, body: catalog.candidates(body)
                )
            guards = list(registrar.guards)
            if isinstance(executor.binding, StaticBinding):
                guards.extend(
                    (
                        GuardSpec("admit", 10, "static", executor.binding),
                        GuardSpec("allow_send", 10, "static", executor.binding),
                    )
                )
            executor.install(guards)

            def schedule(core: tuple[LaneSpec, ...]) -> Kernel:
                return Kernel(
                    [*core, *registrar.lanes],
                    registrar.policies,
                )

            driver = Driver(services, executor, schedule, planning)
            for start in registrar.startup:
                start()
            for hooks in assembly.start_groups():
                with store.transaction() as tx:
                    for hook in hooks:
                        hook.run(tx)
            return cls(
                CoreAPI(store, contracts=ports.contracts), store, driver, services, path
            )
        except BaseException:
            store.close()
            raise

    @contextmanager
    def open_api_connection(self) -> Iterator[CoreAPI]:
        store = Store.open(self.path, self.store.ids, assembly=self.store.assembly)
        try:
            yield CoreAPI(store, contracts=self.services.ports.contracts)
        finally:
            store.close()

    def close(self) -> None:
        self.store.close()
