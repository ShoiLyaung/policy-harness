from dataclasses import dataclass

from .model import Blocked


@dataclass(frozen=True)
class DeploymentAuthorization:
    grants: frozenset[tuple[str, str, str, str]]

    def require(self, principal: str, body: str, revision: str, digest: str) -> None:
        if (principal, body, revision, digest) not in self.grants:
            raise Blocked(
                "UNAUTHORIZED",
                "capability is not authorized for this principal and body revision",
            )
