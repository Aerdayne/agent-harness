from typing import override

from temporalio import workflow

from harness.agents.agent_loop import AgentLoop
from harness.agents.workflows.conversation_workflow import ConversationInput, ConversationOutput, ConversationWorkflow
from harness.sandboxes.activities.create_sandbox import CreateSandbox
from harness.sandboxes.activities.delete_sandbox import DeleteSandbox
from harness.sandboxes.activities.read_file import ReadFile
from harness.sandboxes.activities.run_command import RunCommand
from harness.sandboxes.activities.write_file import WriteFile
from harness.sandboxes.types import SandboxReference


class Analyst(ConversationWorkflow):
    @override
    async def run(self, input: ConversationInput) -> ConversationOutput:
        return await self.converse(
            input,
            AgentLoop(
                workflow=self,
                model=workflow.memo_value("model"),
                system="You answer questions by writing and running code.",
                tools=[RunCommand, WriteFile, ReadFile],
                tenant_id=input.tenant_id,
                stream_key=workflow.info().workflow_id,
                tool_context={"sandbox_id": workflow.info().workflow_id},
            ),
        )

    @override
    async def before_turn(self) -> None:
        await self.execute_activity(CreateSandbox, SandboxReference(sandbox_id=workflow.info().workflow_id))

    @override
    async def on_idle(self) -> None:
        await self.execute_activity(DeleteSandbox, SandboxReference(sandbox_id=workflow.info().workflow_id))
