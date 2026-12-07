from ...kernel import HarnessModule, Registrar, Services
from ...ports import CandidateCapabilities
from ...runtime import Key
from .authorization import DeploymentAuthorization
from .binding import Resolver
from .registry import Registry

__all__ = ["module"]

Authorization = Key[DeploymentAuthorization]("resolver.authorization")
Catalog = Key[Registry]("resolver.registry")
ResolverHandle = Key[Resolver]("resolver.handle")


def bind(services: Services, registrar: Registrar) -> None:
    registry = services.bindings.get(Catalog, Registry(services.ports.contracts))

    auth = services.config.options.get(
        Authorization,
        DeploymentAuthorization(frozenset(), frozenset(), frozenset()),
    )
    resolver = Resolver(registry, auth, services.clock, services.config.age_ms)
    services.bindings.provide(ResolverHandle, resolver)

    def refresh() -> None:
        if not registry.refresh(services.client):
            raise RuntimeError("capability registry refresh failed")

    registrar.query(CandidateCapabilities, lambda db, body: registry.candidates())
    registrar.startup.append(refresh)


def module() -> HarnessModule:
    return HarnessModule("resolver", 10, (), bind=bind)
