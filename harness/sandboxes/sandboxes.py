from datetime import timedelta
from typing import Protocol

from pydantic import BaseModel


class CommandResult(BaseModel):
    exit_code: int
    output: str


class Sandboxes(Protocol):
    async def create(self, sandbox_id: str) -> None: ...

    async def delete(self, sandbox_id: str) -> None: ...

    async def run(self, sandbox_id: str, command: str, timeout: timedelta) -> CommandResult: ...

    async def write_file(self, sandbox_id: str, path: str, content: str) -> None: ...

    async def read_file(self, sandbox_id: str, path: str) -> str: ...
