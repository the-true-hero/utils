"""Identifiers and feature-vector types used by both online components."""

from typing import Annotated

from pydantic import Field, FiniteFloat, StringConstraints

ImageID = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
ModelID = Annotated[str, StringConstraints(min_length=1)]
FeatureVector = Annotated[list[FiniteFloat], Field(min_length=512, max_length=512)]
