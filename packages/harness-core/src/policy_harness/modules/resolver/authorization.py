from dataclasses import dataclass
from typing import Literal

Status = Literal["AUTHORIZED", "CONDITIONAL", "UNAUTHORIZED", "CAPABILITY_UNAVAILABLE"]


@dataclass(frozen=True)
class DeploymentAuthorization:
    grants: frozenset[tuple[str, str, str]]
    clause_kinds: frozenset[str]
    policies: frozenset[str]

    def permits(self, body_id: str, revision: str, digest: str) -> bool:
        return (body_id, revision, digest) in self.grants


CAPABILITY_UNAVAILABLE = "resolver/capability_unavailable"
UNAUTHORIZED = "resolver/unauthorized"
