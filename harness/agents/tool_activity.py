from abc import ABC
from collections.abc import Collection
from typing import ClassVar, final, get_type_hints

from pydantic import BaseModel

from harness.model_client.types import ToolDefinition
from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_input import BaseInput


class ToolActivity[TInput: BaseInput, TOutput: BaseModel](BaseActivity[TInput, TOutput], ABC):
    description: ClassVar[str]
    is_repeat_safe: ClassVar[bool]

    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        for declaration in ("description", "is_repeat_safe"):
            if not hasattr(cls, declaration):
                raise TypeError(f"{cls.__name__} must declare {declaration}")

    @final
    @classmethod
    def input_type(cls) -> type[TInput]:
        return get_type_hints(cls.execute)["input"]

    @final
    @classmethod
    def output_type(cls) -> type[TOutput]:
        return get_type_hints(cls.execute)["return"]

    @final
    @classmethod
    def definition(cls, hidden_fields: Collection[str] = ()) -> ToolDefinition:
        input_schema = cls.input_type().model_json_schema()
        for field in hidden_fields:
            input_schema["properties"].pop(field, None)
        input_schema["required"] = [field for field in input_schema.get("required", []) if field not in hidden_fields]
        return ToolDefinition(name=cls.__name__, description=cls.description, input_schema=input_schema)
