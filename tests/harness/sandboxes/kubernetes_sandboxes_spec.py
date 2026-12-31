import os
import time
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from k8s_agent_sandbox.async_sandbox import AsyncSandbox
from k8s_agent_sandbox.async_sandbox_client import AsyncSandboxClient
from k8s_agent_sandbox.models import SandboxdPodTunnelConnectionConfig
from kubernetes_asyncio import config

from harness.sandboxes.errors import SandboxFileNotFoundError, SandboxNotFoundError
from harness.sandboxes.kubernetes_sandboxes import KubernetesSandboxes

pytestmark = pytest.mark.cluster


def describe_kubernetes_sandboxes() -> None:
    @pytest_asyncio.fixture
    async def sandboxes() -> AsyncIterator[KubernetesSandboxes]:
        api_client = await config.new_client_from_config(context=os.environ["KUBERNETES_CONTEXT"])
        async with AsyncSandboxClient[AsyncSandbox](
            connection_config=SandboxdPodTunnelConnectionConfig(), cleanup=False, api_client=api_client
        ) as client:
            yield KubernetesSandboxes(client, namespace="agent-sandboxes", warm_pool="python")
        await api_client.close()

    @pytest_asyncio.fixture
    async def sandbox_id(sandboxes: KubernetesSandboxes) -> AsyncIterator[str]:
        sandbox_id = f"spec-{uuid4()}"
        await sandboxes.create(sandbox_id)
        yield sandbox_id
        await sandboxes.delete(sandbox_id)

    async def it_runs_a_command_and_returns_its_exit_code_and_output(
        sandboxes: KubernetesSandboxes, sandbox_id: str
    ) -> None:
        result = await sandboxes.run(sandbox_id, "echo out; echo error >&2; exit 3", timeout=timedelta(seconds=10))

        assert result.exit_code == 3
        assert result.output == "out\nerror\n"

    async def it_keeps_files_between_commands(sandboxes: KubernetesSandboxes, sandbox_id: str) -> None:
        await sandboxes.write_file(sandbox_id, "sum.py", "print(19 + 23, file=open('result.txt', 'w'))")

        await sandboxes.run(sandbox_id, "python3 sum.py", timeout=timedelta(seconds=10))

        assert await sandboxes.read_file(sandbox_id, "result.txt") == "42\n"

    async def it_attaches_to_the_existing_sandbox_when_created_again(
        sandboxes: KubernetesSandboxes, sandbox_id: str
    ) -> None:
        await sandboxes.write_file(sandbox_id, "notes.txt", "remember")

        await sandboxes.create(sandbox_id)

        assert await sandboxes.read_file(sandbox_id, "notes.txt") == "remember"

    async def it_starts_empty_after_a_delete(sandboxes: KubernetesSandboxes, sandbox_id: str) -> None:
        await sandboxes.write_file(sandbox_id, "notes.txt", "remember")

        await sandboxes.delete(sandbox_id)
        await sandboxes.create(sandbox_id)

        with pytest.raises(SandboxFileNotFoundError, match="No file notes"):
            await sandboxes.read_file(sandbox_id, "notes.txt")

    async def it_kills_a_command_at_its_timeout(sandboxes: KubernetesSandboxes, sandbox_id: str) -> None:
        started_at = time.monotonic()

        result = await sandboxes.run(sandbox_id, "echo started; sleep 30", timeout=timedelta(seconds=2))

        assert result.exit_code == 124
        assert result.output.startswith("started\n")
        assert time.monotonic() - started_at < 10

    async def it_has_no_outbound_network(sandboxes: KubernetesSandboxes, sandbox_id: str) -> None:
        connect = "import socket; socket.create_connection(('1.1.1.1', 443), timeout=5)"

        result = await sandboxes.run(sandbox_id, f'python3 -c "{connect}"', timeout=timedelta(seconds=15))

        assert result.exit_code == 1

    async def it_does_not_know_a_sandbox_that_was_never_created(sandboxes: KubernetesSandboxes) -> None:
        with pytest.raises(SandboxNotFoundError, match="No sandbox never-created"):
            await sandboxes.run("never-created", "true", timeout=timedelta(seconds=10))

    async def it_deletes_a_sandbox_that_does_not_exist_without_an_error(sandboxes: KubernetesSandboxes) -> None:
        await sandboxes.delete("never-created")
