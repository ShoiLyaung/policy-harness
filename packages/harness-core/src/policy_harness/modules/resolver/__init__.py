from ...evidence import historical_join
from ...kernel import (
    Binding,
    GuardSpec,
    HarnessModule,
    HistoryMatches,
    Registrar,
    SchemaFragment,
    Services,
)
from ...ports import CandidateCapabilities, LiveRead, ResourceAccounted
from ...runtime import Key
from .authorization import DeploymentAuthorization
from .binding import Resolver
from .qualification import Qualification, accounted, live_read
from .registry import Registry

__all__ = ["module"]

Authorization = Key[DeploymentAuthorization]("resolver.authorization")
Catalog = Key[Registry]("resolver.registry")
ResolverHandle = Key[Resolver]("resolver.handle")


def bind_connection(registrar: Registrar) -> None:
    registrar.subscribe(ResourceAccounted, 10, accounted)
    registrar.subscribe(LiveRead, 10, live_read)


def bind(services: Services, registrar: Registrar) -> None:
    registry = services.bindings.get(Catalog, Registry(services.ports.contracts))
    auth = services.config.options.get(
        Authorization,
        DeploymentAuthorization(frozenset(), frozenset(), frozenset()),
    )
    resolver = Resolver(registry, auth, services.clock, services.config.age_ms)
    guard = Qualification(services, resolver)
    services.bindings.provide(Binding, guard)
    services.bindings.provide(ResolverHandle, resolver)
    services.bindings.provide(
        HistoryMatches,
        lambda execution: historical_join(execution, services.ports.authority),
    )
    registrar.guards.extend(
        (
            GuardSpec("admit", 10, "resolver", guard),
            GuardSpec("allow_send", 10, "resolver", guard),
        )
    )

    def refresh() -> None:
        if not registry.refresh(services.client):
            raise RuntimeError("capability registry refresh failed")

    registrar.query(CandidateCapabilities, lambda db, body: registry.candidates())
    registrar.startup.append(refresh)


def module() -> HarnessModule:
    schema = (
        SchemaFragment(
            "resolver",
            ("core",),
            (
                """CREATE TABLE IF NOT EXISTS handoffs(body TEXT,profile TEXT,rid TEXT,controller INTEGER,generation INTEGER,token TEXT,source TEXT,
 PRIMARY KEY(body,profile,rid))""",
            ),
        ),
    )
    return HarnessModule(
        "resolver", 10, schema, bind_connection=bind_connection, bind=bind
    )
