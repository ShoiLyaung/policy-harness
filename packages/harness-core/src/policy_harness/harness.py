from __future__ import annotations

import pkgutil
from collections.abc import Sequence
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path

from .contracts.operations import Operations
from .driver import Driver
from .kernel import (
    Assembly,
    HarnessModule,
    Kernel,
    Services,
)
from .ports import Ports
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
            registrar = assembly.registrar
            for module in assembly.modules:
                if module.bind is not None:
                    module.bind(services, registrar)
            driver = Driver(Kernel(registrar.lanes, registrar.policies))
            for start in registrar.startup:
                start()
            for hooks in assembly.start_groups():
                with store.transaction() as tx:
                    for hook in hooks:
                        hook.run(tx)
            return cls(store, driver, services, path)
        except BaseException:
            store.close()
            raise

    def close(self) -> None:
        self.store.close()
