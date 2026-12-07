from ...kernel import (
    HarnessModule,
    LaneSpec,
    Registrar,
    SchemaFragment,
    Services,
)
from ...ports import ProcessedObservation
from ...runtime import Key
from .inbox import Inbox
from .replay import InputSource

__all__ = ["module"]

Inbound = Key[InputSource | None]("interrupts.inbound")
Identities = Key[dict[str, str]]("interrupts.identities")
InboxHandle = Key[Inbox]("interrupts.handle")


def bind_connection(registrar: Registrar) -> None:
    registrar.query(
        ProcessedObservation,
        lambda db, k: db.one(
            "SELECT * FROM inbox WHERE task=? AND uid=? AND kind='observation' AND processed=1",
            k,
        ),
    )


def bind(services: Services, registrar: Registrar) -> None:
    source = services.bindings.get(Inbound, None)
    if source is None:
        raise ValueError("interrupts requires an inbound port")
    inbox = Inbox(services, source, services.config.options.get(Identities, {}))
    services.bindings.provide(InboxHandle, inbox)
    registrar.lanes.append(LaneSpec("interrupts.ingress", "ingress", 10, inbox.ingress))


def module() -> HarnessModule:
    schema = (
        SchemaFragment(
            "interrupts",
            ("core",),
            (
                """CREATE TABLE IF NOT EXISTS inbox(producer TEXT,boot TEXT,seq INTEGER,task TEXT REFERENCES tasks,kind TEXT,uid TEXT,payload BLOB,processed INTEGER,
 PRIMARY KEY(producer,boot,seq))""",
                """CREATE TABLE IF NOT EXISTS producer_cursors(producer TEXT,boot TEXT,seq INTEGER,PRIMARY KEY(producer,boot))""",
            ),
        ),
    )
    return HarnessModule(
        "interrupts",
        40,
        schema,
        bind_connection=bind_connection,
        bind=bind,
    )
