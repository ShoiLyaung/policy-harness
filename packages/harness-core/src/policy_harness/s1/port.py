from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from ..contracts.operations import PreparedRequest


class TransportIOError(OSError):
    """The transport could not deliver a usable reply."""


@dataclass(frozen=True)
class RawReply:
    status: int
    media_type: str
    body: bytes | bytearray | memoryview


class S1Transport(Protocol):
    def exchange(self, request: PreparedRequest) -> RawReply: ...
