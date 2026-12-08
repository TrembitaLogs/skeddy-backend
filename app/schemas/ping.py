import logging
from datetime import datetime
from typing import Annotated
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, BeforeValidator, Field, field_validator

# The Search App resends the same stats until a ping succeeds, so oversized
# accept_failures are trimmed rather than rejected (a 422 would block the device).
MAX_ACCEPT_FAILURES_PER_PING = 100
_ACCEPT_FAILURE_STR_MAX = 100  # matches the String(100) DB columns


def _truncate(value: object) -> object:
    return value[:_ACCEPT_FAILURE_STR_MAX] if isinstance(value, str) else value


logger = logging.getLogger(__name__)


def _keep_most_recent(value: object) -> object:
    if isinstance(value, list) and len(value) > MAX_ACCEPT_FAILURES_PER_PING:
        logger.warning(
            "Trimming accept_failures from %d to %d items",
            len(value),
            MAX_ACCEPT_FAILURES_PER_PING,
        )
        return value[-MAX_ACCEPT_FAILURES_PER_PING:]
    return value


class AcceptFailureItem(BaseModel):
    """Single accept failure entry reported by search device."""

    reason: Annotated[str, BeforeValidator(_truncate)]
    ride_price: float | None = None
    pickup_time: Annotated[str | None, BeforeValidator(_truncate)] = None
    timestamp: datetime


class DeviceHealth(BaseModel):
    """Health status of the search device."""

    accessibility_enabled: bool | None = None
    lyft_running: bool | None = None
    screen_on: bool | None = None


class PingStats(BaseModel):
    """Batch statistics reported by search device."""

    # Used as a Redis dedup key; the Search App sends a UUID (36 chars).
    batch_id: str = Field(min_length=1, max_length=64)
    cycles_since_last_ping: int = Field(ge=0)
    rides_found: int = Field(ge=0)
    accept_failures: Annotated[list[AcceptFailureItem], BeforeValidator(_keep_most_recent)] = []


class RideStatusReport(BaseModel):
    """Single ride verification status reported by search device."""

    ride_hash: str = Field(min_length=1)
    present: bool


class DeviceLocation(BaseModel):
    """GPS coordinates of the search device."""

    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class PingRequest(BaseModel):
    """Request schema for POST /ping from search device."""

    timezone: str = Field(min_length=1)

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, v: str) -> str:
        try:
            ZoneInfo(v)
        except (ZoneInfoNotFoundError, KeyError, ValueError):
            raise ValueError("INVALID_TIMEZONE")
        return v

    app_version: str = Field(min_length=1)
    device_health: DeviceHealth | None = None
    stats: PingStats | None = None
    last_cycle_duration_ms: int | None = None
    ride_statuses: list[RideStatusReport] | None = Field(default=None, max_length=100)
    location: DeviceLocation | None = None


class PingFiltersResponse(BaseModel):
    """Minimal filters included in ping response (only fields needed by search device)."""

    min_price: float


class VerifyRideItem(BaseModel):
    """Single ride hash for Search App to verify presence in Lyft Driver."""

    ride_hash: str


class PingResponse(BaseModel):
    """Response schema for POST /ping."""

    search: bool
    interval_seconds: int
    force_update: bool = False
    update_url: str | None = None
    reason: str | None = None
    filters: PingFiltersResponse
    verify_rides: list[VerifyRideItem] = []
