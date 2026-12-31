from datetime import timedelta

from k8s_agent_sandbox.async_sandbox import AsyncSandbox
from k8s_agent_sandbox.async_sandbox_client import AsyncSandboxClient
from k8s_agent_sandbox.commands.async_command_executor import AsyncCommandExecutor
from k8s_agent_sandbox.exceptions import SandboxNotFoundError as ClaimNotFoundError
from k8s_agent_sandbox.exceptions import SandboxRequestError
from k8s_agent_sandbox.files.async_filesystem import AsyncFilesystem

from harness.sandboxes.errors import SandboxFileNotFoundError, SandboxNotFoundError
from harness.sandboxes.sandboxes import CommandResult


class KubernetesSandboxes:
    _client: AsyncSandboxClient[AsyncSandbox]
    _namespace: str
    _warm_pool: str

    def __init__(self, client: AsyncSandboxClient[AsyncSandbox], namespace: str, warm_pool: str) -> None:
        self._client = client
        self._namespace = namespace
        self._warm_pool = warm_pool

    async def create(self, sandbox_id: str) -> None:
        await self._client.create_sandbox(
            warmpool=self._warm_pool, namespace=self._namespace, claim_name=sandbox_id, adopt_existing=True
        )

    async def delete(self, sandbox_id: str) -> None:
        await self._client.delete_sandbox(sandbox_id, namespace=self._namespace)
        if await self._client.k8s_helper.get_sandbox_claim(sandbox_id, self._namespace):
            raise RuntimeError(f"Sandbox {sandbox_id} was not deleted")

    async def run(self, sandbox_id: str, command: str, timeout: timedelta) -> CommandResult:
        commands, _ = await self._sandbox(sandbox_id)
        result = await commands.run(command, command_timeout=timeout.total_seconds())
        return CommandResult(exit_code=result.exit_code, output=result.stdout + result.stderr)

    async def write_file(self, sandbox_id: str, path: str, content: str) -> None:
        _, files = await self._sandbox(sandbox_id)
        await files.write(path, content)

    async def read_file(self, sandbox_id: str, path: str) -> str:
        _, files = await self._sandbox(sandbox_id)
        try:
            return (await files.read(path)).decode()
        except SandboxRequestError as error:
            if error.status_code == 404:
                raise SandboxFileNotFoundError(f"No file {path}") from error
            raise

    async def _sandbox(self, sandbox_id: str) -> tuple[AsyncCommandExecutor, AsyncFilesystem]:
        try:
            sandbox = await self._client.get_sandbox(sandbox_id, namespace=self._namespace)
        except ClaimNotFoundError as error:
            raise SandboxNotFoundError(f"No sandbox {sandbox_id}") from error
        if sandbox.commands is None or sandbox.files is None:
            raise RuntimeError(f"The connection to sandbox {sandbox_id} is closed")
        return sandbox.commands, sandbox.files
