"""Validated Redis protocol shared by feature producers and GPU consumers."""

from typing import Annotated, Literal

from pydantic import BaseModel, Field, StringConstraints

from truehero.schemas import FeatureVector, ImageID, ModelID


class ImageReference(BaseModel):
    id: ImageID
    key: Annotated[str, StringConstraints(pattern=r"^(originals|queries)/.+$")]


class InferenceRequest(BaseModel):
    model_id: ModelID
    items: Annotated[list[ImageReference], Field(min_length=1, max_length=128)]


class FeatureMetadata(BaseModel):
    protocol: Literal[1] = 1
    model_id: ModelID
    preprocessing: str
    dimension: Literal[512] = 512


class FeatureItem(BaseModel):
    id: ImageID
    vector: FeatureVector
    feature_source: Literal["inference"]
    feature_reused: bool


class InferenceResult(BaseModel):
    model_id: ModelID
    items: list[FeatureItem]
