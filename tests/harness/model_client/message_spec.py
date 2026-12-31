from harness.model_client.types import Message, ProviderPart, Role, Text, ToolCall, ToolResult


def describe_message() -> None:
    def describe_without_provider_data() -> None:
        def it_keeps_the_text_and_the_tool_calls_in_their_plain_form() -> None:
            message = Message(
                role=Role.ASSISTANT,
                parts=[
                    ProviderPart(data={"type": "reasoning", "id": "rs_1"}),
                    Text(text="Let me look.", provider_data={"type": "message", "id": "msg_1"}),
                    ToolCall(
                        id="call_1",
                        name="GetOrder",
                        arguments={"order_id": "A1"},
                        provider_data={"type": "function_call", "id": "fc_1"},
                    ),
                ],
            )

            assert message.without_provider_data() == Message(
                role=Role.ASSISTANT,
                parts=[Text(text="Let me look."), ToolCall(id="call_1", name="GetOrder", arguments={"order_id": "A1"})],
            )

        def it_keeps_tool_results() -> None:
            message = Message(role=Role.USER, parts=[ToolResult(tool_call_id="call_1", content="No order B2")])

            assert message.without_provider_data() == message
