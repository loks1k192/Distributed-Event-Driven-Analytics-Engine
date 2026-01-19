"""Domain models for telemetry events and analytics."""

from datetime import datetime
from enum import Enum
from typing import Any, Dict, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator


class EventType(str, Enum):
    """Types of telemetry events."""

    METRIC = "metric"
    LOG = "log"
    TRACE = "trace"
    ALERT = "alert"


class TelemetryEvent(BaseModel):
    """Domain model for a telemetry event."""

    event_id: UUID = Field(default_factory=uuid4, description="Unique event identifier")
    event_type: EventType = Field(description="Type of telemetry event")
    timestamp: datetime = Field(default_factory=datetime.utcnow, description="Event timestamp")
    source: str = Field(..., min_length=1, max_length=255, description="Event source identifier")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Additional event metadata")
    payload: Dict[str, Any] = Field(..., description="Event payload data")

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, v: datetime) -> datetime:
        """Ensure timestamp is timezone-aware (UTC)."""
        if v.tzinfo is None:
            # Assume UTC if timezone-naive
            return v.replace(tzinfo=None)
        return v

    class Config:
        """Pydantic configuration."""

        use_enum_values = True
        json_encoders = {
            datetime: lambda v: v.isoformat(),
            UUID: lambda v: str(v),
        }


class ProcessedEvent(BaseModel):
    """Domain model for a processed event with analytics metadata."""

    event_id: UUID
    event_type: EventType
    timestamp: datetime
    source: str
    processed_at: datetime = Field(default_factory=datetime.utcnow)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    payload: Dict[str, Any]

    class Config:
        """Pydantic configuration."""

        use_enum_values = True
        json_encoders = {
            datetime: lambda v: v.isoformat(),
            UUID: lambda v: str(v),
        }


class MetricAggregation(BaseModel):
    """Domain model for real-time metric aggregations."""

    metric_key: str
    count: int
    window_start: datetime
    window_end: datetime
    aggregated_at: datetime = Field(default_factory=datetime.utcnow)
