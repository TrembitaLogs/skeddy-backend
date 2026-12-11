from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Request, Response
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.dependencies.auth import get_current_user
from app.middleware.rate_limiter import get_user_key, limiter
from app.models.manual_ride import ManualRide
from app.models.user import User
from app.schemas.errors import BEARER_TOKEN_ERRORS, responses_for
from app.schemas.manual_rides import (
    AddManualRideRequest,
    AddManualRideResponse,
    ManualRideResponse,
    ManualRidesListResponse,
)

router = APIRouter(prefix="/demo", tags=["demo"])


@router.post(
    "/rides",
    response_model=AddManualRideResponse,
    status_code=201,
    responses=responses_for(
        {
            401: BEARER_TOKEN_ERRORS,
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("1/minute", key_func=get_user_key, per_method=True)
async def add_manual_ride(
    request: Request,
    response: Response,
    body: AddManualRideRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Log a ride by hand. No credits, no verification."""
    assert body.online_time is not None  # filled in by the request validator
    ride = ManualRide(
        user_id=current_user.id,
        pickup_time=datetime.fromtimestamp(body.pickup_time, UTC),
        online_time=datetime.fromtimestamp(body.online_time, UTC),
        pickup_address=body.pickup_address,
        dropoff_address=body.dropoff_address,
        cost=body.cost,
        currency=body.currency,
    )
    db.add(ride)
    await db.commit()
    return AddManualRideResponse(ride_id=ride.id)


@router.get(
    "/rides",
    response_model=ManualRidesListResponse,
    responses=responses_for(
        {
            401: BEARER_TOKEN_ERRORS,
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("1/minute", key_func=get_user_key, per_method=True)
async def list_manual_rides(
    request: Request,
    response: Response,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Every user's manual rides, latest pickup first."""
    result = await db.scalars(
        select(ManualRide).order_by(ManualRide.pickup_time.desc(), ManualRide.id)
    )
    return ManualRidesListResponse(rides=[ManualRideResponse.from_model(r) for r in result])
