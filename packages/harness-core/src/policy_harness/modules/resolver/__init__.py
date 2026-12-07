from ...kernel import HarnessModule, Registrar, Services
from ...ports import CandidateCapabilities
from ...runtime import Key
from .registry import Registry

__all__ = ["module"]

Catalog = Key[Registry]("resolver.registry")


def bind(services: Services, registrar: Registrar) -> None:
    registry = services.bindings.get(Catalog, Registry(services.ports.contracts))

    def refresh() -> None:
        if not registry.refresh(services.client):
            raise RuntimeError("capability registry refresh failed")

    registrar.query(CandidateCapabilities, lambda db, body: registry.candidates())
    registrar.startup.append(refresh)


def module() -> HarnessModule:
    return HarnessModule("resolver", 10, (), bind=bind)
