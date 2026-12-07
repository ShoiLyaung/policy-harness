from ...kernel import HarnessModule, Registrar, Services
from . import briefs, rearm


def bind_connection(registrar: Registrar) -> None:
    briefs.bind_connection(registrar)
    rearm.bind_connection(registrar)


def bind(services: Services, registrar: Registrar) -> None:
    briefs.bind(services, registrar)
    rearm.bind(services, registrar)


def module() -> HarnessModule:
    phases, phase_migrations = briefs.storage()
    retries, retry_migrations = rearm.storage()
    return HarnessModule(
        "monitoring",
        20,
        phases + retries,
        phase_migrations + retry_migrations,
        bind_connection=bind_connection,
        bind=bind,
    )
