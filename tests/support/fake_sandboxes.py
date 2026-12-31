import asyncio
import shutil
from datetime import timedelta
from pathlib import Path

from harness.sandboxes.errors import SandboxFileNotFoundError, SandboxNotFoundError
from harness.sandboxes.sandboxes import CommandResult


class FakeSandboxes:
    _root: Path

    created: list[str]
    deleted: list[str]

    def __init__(self, root: Path) -> None:
        self._root = root
        self.created = []
        self.deleted = []

    async def create(self, sandbox_id: str) -> None:
        if not (self._root / sandbox_id).exists():
            (self._root / sandbox_id).mkdir()
            self.created.append(sandbox_id)

    async def delete(self, sandbox_id: str) -> None:
        if (self._root / sandbox_id).exists():
            shutil.rmtree(self._root / sandbox_id)
            self.deleted.append(sandbox_id)

    async def run(self, sandbox_id: str, command: str, timeout: timedelta) -> CommandResult:
        process = await asyncio.create_subprocess_shell(
            command,
            cwd=self._directory(sandbox_id),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        try:
            async with asyncio.timeout(timeout.total_seconds()):
                output, _ = await process.communicate()
        except TimeoutError:
            process.kill()
            return CommandResult(exit_code=124, output=f"Command timed out after {timeout.total_seconds():g} seconds")
        return CommandResult(exit_code=process.returncode or 0, output=output.decode())

    async def write_file(self, sandbox_id: str, path: str, content: str) -> None:
        (self._directory(sandbox_id) / path).write_text(content)

    async def read_file(self, sandbox_id: str, path: str) -> str:
        file = self._directory(sandbox_id) / path
        if not file.exists():
            raise SandboxFileNotFoundError(f"No file {path}")
        return file.read_text()

    def _directory(self, sandbox_id: str) -> Path:
        if not (self._root / sandbox_id).exists():
            raise SandboxNotFoundError(f"No sandbox {sandbox_id}")
        return self._root / sandbox_id
