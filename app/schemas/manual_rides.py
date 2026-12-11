import uuid
from decimal import Decimal
from typing import Annotated

from pydantic import AfterValidator, BaseModel, Field, StringConstraints

from app.models.manual_ride import ManualRide

# Unix seconds up to 2100-01-01: keeps datetime conversion in range.
UnixSeconds = Annotated[int, Field(ge=0, le=4_102_444_800)]


def _no_nul(v: str) -> str:
    # Postgres text rejects the NUL character.
    if "\x00" in v:
        raise ValueError("must not contain the NUL character")
    return v


Address = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1, max_length=255),
    AfterValidator(_no_nul),
]


class AddManualRideRequest(BaseModel):
    """Request schema for POST /demo/rides."""

    pickup_time: UnixSeconds
    pickup_address: Address
    dropoff_address: Address
    cost: Decimal = Field(gt=0, le=500, decimal_places=2)
    # Optional: defaults to 30 minutes before pickup.
    online_time: UnixSeconds | None = None
    currency: str = Field(default="USD", pattern=r"^[A-Z]{3,4}$")


class ManualRideResponse(BaseModel):
    """One manual ride; times are Unix seconds."""

    id: uuid.UUID
    pickup_time: int
    online_time: int
    pickup_address: str
    dropoff_address: str
    cost: float

    @classmethod
    def from_model(cls, ride: ManualRide) -> "ManualRideResponse":
        return cls(
            id=ride.id,
            pickup_time=int(ride.pickup_time.timestamp()),
            online_time=int(ride.online_time.timestamp()),
            pickup_address=ride.pickup_address,
            dropoff_address=ride.dropoff_address,
            cost=float(ride.cost),
        )


class AddManualRideResponse(BaseModel):
    """Response schema for POST /demo/rides, shaped like POST /rides."""

    ok: bool = True
    ride_id: uuid.UUID


class ManualRidesListResponse(BaseModel):
    """Response schema for GET /demo/rides."""

    rides: list[ManualRideResponse]
