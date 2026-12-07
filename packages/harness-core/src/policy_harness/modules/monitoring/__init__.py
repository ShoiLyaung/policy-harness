from ...kernel import HarnessModule
from . import briefs


def module() -> HarnessModule:
    phases, phase_migrations = briefs.storage()
    return HarnessModule(
        "monitoring",
        20,
        phases,
        phase_migrations,
        bind=briefs.bind,
    )
