from ...kernel import HarnessModule
from . import briefs


def module() -> HarnessModule:
    phases, phase_migrations = briefs.storage()
    return HarnessModule(
        "monitoring",
        20,
        phases,
        phase_migrations,
        bind_connection=briefs.bind_connection,
        bind=briefs.bind,
    )
