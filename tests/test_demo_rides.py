"""Tests for manual rides: POST and GET /demo/rides."""

from uuid import UUID

import pytest
from limits.storage import MemoryStorage
from sqlalchemy import func, select

from app.middleware.rate_limiter import limiter
from app.models.credit_balance import CreditBalance
from app.models.credit_transaction import CreditTransaction
from app.models.manual_ride import ManualRide
from app.models.ride import Ride

URL = "/api/v1/demo/rides"

PICKUP_TS = 1_796_000_000  # 2026-11-30T00:53:20Z
RIDE_FIELDS = {"id", "pickup_time", "online_time", "pickup_address", "dropoff_address", "cost"}


def _body(**overrides):
    body = {
        "pickup_time": PICKUP_TS,
        "pickup_address": "Newark Airport Terminal B",
        "dropoff_address": "Main St & Oak Ave",
        "cost": 42.5,
    }
    body.update(overrides)
    return body


async def _register(client, email):
    resp = await client.post(
        "/api/v1/auth/register", json={"email": email, "password": "securePass1"}
    )
    assert resp.status_code == 201
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


async def _add(ac, **overrides):
    """POST a ride, then read it back from the list by the returned ride_id."""
    resp = await ac.client.post(URL, json=_body(**overrides), headers=ac.headers)
    assert resp.status_code == 201
    ride_id = resp.json()["ride_id"]
    rides = (await ac.client.get(URL, headers=ac.headers)).json()["rides"]
    return next(r for r in rides if r["id"] == ride_id)


class TestAddManualRide:
    async def test_returns_ok_and_ride_id(self, authenticated_client):
        ac = authenticated_client

        resp = await ac.client.post(URL, json=_body(), headers=ac.headers)

        assert resp.status_code == 201
        data = resp.json()
        assert set(data) == {"ok", "ride_id"}
        assert data["ok"] is True
        UUID(data["ride_id"])

    async def test_stores_the_ride(self, authenticated_client):
        ride = await _add(authenticated_client)
        assert set(ride) == RIDE_FIELDS
        assert ride["pickup_time"] == PICKUP_TS
        assert ride["pickup_address"] == "Newark Airport Terminal B"
        assert ride["dropoff_address"] == "Main St & Oak Ave"
        assert ride["cost"] == 42.5

    async def test_online_time_defaults_to_30_minutes_before_pickup(self, authenticated_client):
        ride = await _add(authenticated_client)
        assert ride["online_time"] == PICKUP_TS - 30 * 60

    async def test_keeps_online_time_when_sent(self, authenticated_client):
        ride = await _add(authenticated_client, online_time=PICKUP_TS - 7200)
        assert ride["online_time"] == PICKUP_TS - 7200

    async def test_online_time_equal_to_pickup_is_allowed(self, authenticated_client):
        ride = await _add(authenticated_client, online_time=PICKUP_TS)
        assert ride["online_time"] == PICKUP_TS

    async def test_stores_owner_and_currency(self, authenticated_client, db_session):
        ac = authenticated_client
        await ac.client.post(URL, json=_body(currency="EUR"), headers=ac.headers)
        await ac.client.post(URL, json=_body(), headers=ac.headers)

        rows = (await db_session.scalars(select(ManualRide).order_by(ManualRide.created_at))).all()
        assert [r.user_id for r in rows] == [UUID(ac.user_id)] * 2
        assert [r.currency for r in rows] == ["EUR", "USD"]

    async def test_does_not_charge_or_create_a_lyft_ride(self, authenticated_client, db_session):
        ac = authenticated_client
        uid = UUID(ac.user_id)

        resp = await ac.client.post(URL, json=_body(), headers=ac.headers)

        assert resp.status_code == 201
        balance = await db_session.scalar(
            select(CreditBalance.balance).where(CreditBalance.user_id == uid)
        )
        assert balance == 10  # the fixture's bonus, untouched
        txns = await db_session.scalar(
            select(func.count())
            .select_from(CreditTransaction)
            .where(CreditTransaction.user_id == uid)
        )
        assert txns == 1  # only the fixture's bonus
        assert await db_session.scalar(select(func.count()).select_from(Ride)) == 0

    async def test_requires_auth(self, app_client):
        resp = await app_client.post(URL, json=_body())
        assert resp.status_code == 401

    @pytest.mark.parametrize(
        "field",
        ["pickup_time", "pickup_address", "dropoff_address", "cost"],
    )
    async def test_every_field_is_required(self, authenticated_client, field):
        ac = authenticated_client
        body = _body()
        del body[field]
        resp = await ac.client.post(URL, json=body, headers=ac.headers)
        assert resp.status_code == 422

    @pytest.mark.parametrize(
        "overrides",
        [
            {"cost": 0},
            {"cost": -1},
            {"cost": 500.01},
            {"cost": 1.234},
            {"pickup_time": -1},
            {"pickup_time": 10**12},
            {"online_time": 10**12},
            {"online_time": PICKUP_TS + 1},
            {"pickup_time": 1799},
            {"pickup_address": "   "},
            {"dropoff_address": "x" * 256},
            {"pickup_address": "a\x00b"},
            {"currency": "usd"},
            {"currency": "DOLLAR"},
        ],
    )
    async def test_rejects_invalid_values(self, authenticated_client, overrides):
        ac = authenticated_client
        resp = await ac.client.post(URL, json=_body(**overrides), headers=ac.headers)
        assert resp.status_code == 422

    async def test_cost_of_exactly_500_is_allowed(self, authenticated_client):
        ride = await _add(authenticated_client, cost=500)
        assert ride["cost"] == 500

    async def test_addresses_are_trimmed(self, authenticated_client):
        ride = await _add(authenticated_client, pickup_address="  12 Elm St  ")
        assert ride["pickup_address"] == "12 Elm St"


class TestListManualRides:
    async def test_lists_every_users_rides_latest_pickup_first(self, authenticated_client):
        ac = authenticated_client
        other = await _register(ac.client, "other-manual@example.com")
        for ts, headers in (
            (PICKUP_TS, ac.headers),
            (PICKUP_TS + 7200, other),
            (PICKUP_TS - 7200, ac.headers),
        ):
            resp = await ac.client.post(URL, json=_body(pickup_time=ts), headers=headers)
            assert resp.status_code == 201

        resp = await ac.client.get(URL, headers=ac.headers)

        assert resp.status_code == 200
        rides = resp.json()["rides"]
        assert [r["pickup_time"] for r in rides] == [
            PICKUP_TS + 7200,
            PICKUP_TS,
            PICKUP_TS - 7200,
        ]
        assert all(set(r) == RIDE_FIELDS for r in rides)

    async def test_empty_list(self, authenticated_client):
        ac = authenticated_client
        resp = await ac.client.get(URL, headers=ac.headers)
        assert resp.status_code == 200
        assert resp.json() == {"rides": []}

    async def test_requires_auth(self, app_client):
        resp = await app_client.get(URL)
        assert resp.status_code == 401


class TestRateLimit:
    @pytest.fixture
    def rate_limited(self):
        original_storage = limiter._limiter.storage
        limiter._limiter.storage = MemoryStorage()
        limiter.enabled = True
        yield
        limiter._limiter.storage = original_storage
        limiter.enabled = False

    @pytest.mark.parametrize("method", ["post", "get"])
    async def test_one_call_per_minute_per_user(self, authenticated_client, rate_limited, method):
        ac = authenticated_client
        other = await _register(ac.client, "other-limit@example.com")
        kwargs = {"json": _body()} if method == "post" else {}
        call = getattr(ac.client, method)

        assert (await call(URL, headers=ac.headers, **kwargs)).status_code in (200, 201)
        second = await call(URL, headers=ac.headers, **kwargs)
        assert second.status_code == 429
        assert second.json()["error"]["code"] == "RATE_LIMIT_EXCEEDED"
        # The limit is per user, not shared.
        assert (await call(URL, headers=other, **kwargs)).status_code in (200, 201)

    async def test_get_and_post_have_separate_limits(self, authenticated_client, rate_limited):
        # Both share one path: without per-method scoping one call would block the other.
        ac = authenticated_client
        assert (await ac.client.get(URL, headers=ac.headers)).status_code == 200
        assert (await ac.client.post(URL, json=_body(), headers=ac.headers)).status_code == 201
