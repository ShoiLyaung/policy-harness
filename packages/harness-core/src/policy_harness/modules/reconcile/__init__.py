from collections.abc import Callable

from ...kernel import (
    CancelSettlement,
    HarnessModule,
    OpenHook,
    Registrar,
    Services,
    lane,
)
from ...model import Document
from ...ports import (
    PendingScope,
    TerminalLedgerObserved,
)
from ...runtime import Key
from ...store.sqlite import Tx
from .cancel import on_terminal, repair_cancel, repair_withdraw
from .ledger import Reconciler

__all__ = ["module"]

AbsencePolicy = Key[Callable[[Document, Document], bool] | None]("reconcile.absence")
ReconcileHandle = Key[Reconciler]("reconcile.handle")


def restart_lookup(tx: Tx) -> None:
    tx.db.execute(
        "UPDATE attempts SET state='RECONCILING',view='RECONCILING' "
        "WHERE inv IN (SELECT inv FROM resume_checks)"
    )


def bind_connection(registrar: Registrar) -> None:
    registrar.on_open.append(
        OpenHook("driver_start", 101, restart_lookup, group="restart_ledger")
    )
    registrar.on_open.append(OpenHook("connection", 60, repair_withdraw))
    registrar.on_open.append(OpenHook("connection", 70, repair_cancel))
    registrar.subscribe(TerminalLedgerObserved, 30, on_terminal)
    registrar.query(
        PendingScope,
        lambda db, k: db.rows(
            "SELECT a.eid,o.payload FROM attempts a JOIN outbox o USING(inv) JOIN tasks t USING(task) "
            "LEFT JOIN execution_revisions e ON e.eid=a.eid AND e.revision=a.latest "
            "WHERE t.body=? AND a.inv!=? AND (a.state IN ('RECONCILING','CREATE_POSSIBLY_SENT') "
            "OR (a.state IN ('DISPATCHED','VERIFY') AND (o.frozen=1 OR a.view='UNKNOWN' "
            "OR json_extract(CAST(e.payload AS TEXT),'$.cancel.state') IN ('ACCEPTED','COMPLETED') "
            "OR json_extract(CAST(e.payload AS TEXT),'$.state')='STOPPING') AND a.view!='QUARANTINED'))",
            k,
        ),
    )


def bind(services: Services, registrar: Registrar) -> None:
    reconciler = Reconciler(services)
    reconciler.absence.excludes_prior = services.bindings.get(AbsencePolicy, None)
    services.bindings.provide(ReconcileHandle, reconciler)
    services.bindings.provide(CancelSettlement, reconciler.finalize_cancel)
    registrar.lanes.append(lane("reconcile.lookup", 130, reconciler.step))


def module() -> HarnessModule:
    return HarnessModule(
        "reconcile", 30, (), bind_connection=bind_connection, bind=bind
    )
