from typing import ClassVar

from pydantic import BaseModel, ConfigDict


class BaseInput(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(extra="forbid")
