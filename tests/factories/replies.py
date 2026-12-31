from typing import Any

from tests.support.scripted_models.scripted_model import UseTool


def use_tool(name: str, **arguments: Any) -> UseTool:
    return UseTool(name=name, arguments=arguments, call_id="_".join(["call", name, *map(str, arguments.values())]))
