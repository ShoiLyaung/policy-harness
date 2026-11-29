from typing import Protocol

from .canonical import brief_content_digest
from .contracts.registry import ContractRegistry
from .model import Blocked, Wire


class BriefSink(Protocol):
    def push(self, message: bytes) -> None: ...


class BriefScheduler:
    def __init__(
        self,
        contracts: ContractRegistry,
        sink: BriefSink,
        producer: str,
        boot: str,
        lease_ns: int = 600_000_000,
        period_ns: int = 200_000_000,
    ) -> None:
        self.contracts = contracts
        self.sink = sink
        self.producer = producer
        self.boot = boot
        if not 0 < period_ns < lease_ns:
            raise ValueError("refresh interval must fit within lease")
        self.period_ns = period_ns
        self.lease_ns = lease_ns

    def bind(self, inv: Wire, card: Wire, brief_id: str, seq: int) -> Wire:
        roles = {b["role"]: b["resource_id"] for b in inv["bindings"]}
        targets = {t["entity_id"]: t for t in inv["targets"]}
        clauses = []
        for need in card.get("monitoring_requirements", {}).get("needs", []):
            try:
                arguments = {}
                for binding in need["argument_bindings"]:
                    source = binding["source"]
                    if source == "CONSTANT":
                        value = binding["value"]
                    elif source == "TARGET":
                        entity = targets[
                            inv["params"][binding["selector"].removeprefix("$.")]
                        ]
                        value = [entity] if binding["cardinality"] == "MANY" else entity
                    elif source == "FORBIDDEN_TARGETS":
                        value = inv["forbidden_targets"]
                    else:
                        raise KeyError(source)
                    arguments[binding["argument"]] = value
                kind = need["kind_id"]
                if not kind.startswith("generic/") or not kind.endswith("@1"):
                    raise KeyError(kind)
                name = kind.removeprefix("generic/").removesuffix("@1")
                self.contracts.validate(
                    f"./schemas/monitoring-clause-kinds.schema.json#/$defs/{name}",
                    arguments,
                )
                clause = {
                    "clause_id": need["slot"],
                    "kind_id": kind,
                    "arguments": arguments,
                    "evidence_selectors": [
                        roles[r] if r != "invocation" else r
                        for r in need["evidence_roles"]
                    ],
                    "required": need["required"],
                    "applicability": "phase.active",
                    "resource_ids": [roles[r] for r in need["resource_roles"]],
                }
                for k in ("on_coverage_loss", "arming_grace_policy_ref"):
                    if k in need:
                        clause[k] = need[k]
                clauses.append(clause)
            except KeyError as exc:
                if need["required"]:
                    raise Blocked(
                        "BLOCKED", "required monitoring binding missing"
                    ) from exc
        phase = {
            k: inv[k]
            for k in (
                "body_ref",
                "task_id",
                "goal_revision",
                "plan_node_id",
                "attempt",
                "invocation_id",
            )
        }
        phase.update(
            phase_id=brief_id,
            resources=[
                {k: b[k] for k in ("resource_id", "access")} for b in inv["bindings"]
            ],
        )
        issued = inv["issued_at"]
        brief = {
            "protocol_version": "1.0.0",
            "brief_id": brief_id,
            "producer": {"id": self.producer, "boot_id": self.boot, "sequence": seq},
            "authority_generation": 1,
            "command_seq": 1,
            "phase": phase,
            "issued_at": issued,
            "sent_at": issued,
            "valid_from": issued,
            "valid_until": {**issued, "t": issued["t"] + self.lease_ns},
            "expected_protection_epoch": inv["safety"]["expected_protection_epoch"],
            "capability_ref": inv["capability_ref"],
            "clauses": clauses,
        }
        brief["content_digest"] = brief_content_digest(brief)
        self.contracts.validate("./schemas/monitoring-brief.schema.json", brief)
        return brief
