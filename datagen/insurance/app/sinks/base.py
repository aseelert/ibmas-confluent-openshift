from dataclasses import dataclass, field
from typing import Any, Protocol


@dataclass
class WriteResult:
    sink: str
    ok: bool
    customers: int = 0
    policies: int = 0
    message: str = ""
    errors: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {"sink": self.sink, "ok": self.ok, "customers": self.customers, "policies": self.policies,
                "message": self.message, "errors": self.errors[:10]}


class Sink(Protocol):
    name: str
    enabled: bool

    def test_connection(self) -> tuple[bool, str]: ...
    def write(self, customers: list[dict], policies: list[dict], locale: str) -> WriteResult: ...
