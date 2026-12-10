"""The registration bonus goes to a verified email address once, across account deletions."""

import hashlib
from uuid import UUID

import pytest
from sqlalchemy import func, select

from app.models.credit_balance import CreditBalance
from app.models.credit_transaction import CreditTransaction, TransactionType
from app.models.registration_bonus_claim import RegistrationBonusClaim
from app.services.auth_service import store_verify_code

_PASSWORD = "securePass1"
_CODE = "593817"


async def _register_and_verify(app_client, fake_redis, email: str) -> dict:
    resp = await app_client.post(
        "/api/v1/auth/register", json={"email": email, "password": _PASSWORD}
    )
    assert resp.status_code == 201
    data = resp.json()
    headers = {"Authorization": f"Bearer {data['access_token']}"}
    await store_verify_code(fake_redis, data["user_id"], _CODE)
    resp = await app_client.post(
        "/api/v1/auth/verify-email", json={"code": _CODE}, headers=headers
    )
    assert resp.status_code == 200
    return {"user_id": data["user_id"], "headers": headers}


async def _balance(db_session, user_id: str) -> int:
    return await db_session.scalar(
        select(CreditBalance.balance).where(CreditBalance.user_id == UUID(user_id))
    )


async def _bonus_rows(db_session) -> int:
    return await db_session.scalar(
        select(func.count())
        .select_from(CreditTransaction)
        .where(CreditTransaction.type == TransactionType.REGISTRATION_BONUS)
    )


async def _delete(app_client, account: dict) -> None:
    resp = await app_client.request(
        "DELETE",
        "/api/v1/auth/account",
        json={"password": _PASSWORD},
        headers=account["headers"],
    )
    assert resp.status_code == 200


async def test_reregistering_a_deleted_email_gets_no_second_bonus(
    app_client, fake_redis, db_session
):
    first = await _register_and_verify(app_client, fake_redis, "farm@example.com")
    assert await _balance(db_session, first["user_id"]) > 0
    await _delete(app_client, first)

    # Case variant of the same mailbox.
    second = await _register_and_verify(app_client, fake_redis, "Farm@Example.com")

    assert await _balance(db_session, second["user_id"]) == 0
    assert await _bonus_rows(db_session) == 1


async def test_plus_tag_variants_share_one_bonus(app_client, fake_redis, db_session):
    """me+1@ and me+2@ land in one mailbox, so verifying both pays the bonus once."""
    first = await _register_and_verify(app_client, fake_redis, "me+1@example.com")
    assert await _balance(db_session, first["user_id"]) > 0

    second = await _register_and_verify(app_client, fake_redis, "Me+2@example.com")

    assert await _balance(db_session, second["user_id"]) == 0
    assert await _bonus_rows(db_session) == 1


async def test_gmail_dot_variants_share_one_bonus(app_client, fake_redis, db_session):
    first = await _register_and_verify(app_client, fake_redis, "farmer@gmail.com")
    assert await _balance(db_session, first["user_id"]) > 0

    second = await _register_and_verify(app_client, fake_redis, "f.a.rmer@googlemail.com")

    assert await _balance(db_session, second["user_id"]) == 0
    assert await _bonus_rows(db_session) == 1


@pytest.mark.parametrize("email", ["d.ots@gmail.com", "me+1@example.com"])
async def test_claim_under_the_pre_mailbox_key_still_blocks_its_address(
    app_client, fake_redis, db_session, email
):
    """A deleted account left only the old key (address lowercased, nothing dropped)."""
    old_key = hashlib.sha256(email.encode()).hexdigest()
    db_session.add(RegistrationBonusClaim(email_hash=old_key))
    await db_session.commit()

    account = await _register_and_verify(app_client, fake_redis, email)

    assert await _balance(db_session, account["user_id"]) == 0
    assert await _bonus_rows(db_session) == 0


async def test_claim_stays_with_the_address_after_the_account_moves_away(
    app_client, fake_redis, db_session
):
    """The claim is keyed on the address, not the account that later changed it."""
    owner = await _register_and_verify(app_client, fake_redis, "first@example.com")
    resp = await app_client.post(
        "/api/v1/auth/change-email",
        json={"new_email": "moved@example.com", "password": _PASSWORD},
        headers=owner["headers"],
    )
    assert resp.status_code == 200
    await store_verify_code(fake_redis, owner["user_id"], _CODE, new_email="moved@example.com")
    resp = await app_client.post(
        "/api/v1/auth/verify-email", json={"code": _CODE}, headers=owner["headers"]
    )
    assert resp.status_code == 200
    await _delete(app_client, owner)

    again = await _register_and_verify(app_client, fake_redis, "first@example.com")

    assert await _balance(db_session, again["user_id"]) == 0


async def test_same_account_never_gets_a_second_bonus(app_client, fake_redis, db_session):
    """Re-verification under a new address (e.g. admin cleared email_verified) pays nothing."""
    from app.models.user import User

    account = await _register_and_verify(app_client, fake_redis, "once@example.com")
    balance = await _balance(db_session, account["user_id"])
    user = await db_session.get(User, UUID(account["user_id"]))
    user.email = "fresh-address@example.com"
    user.email_verified = False
    await db_session.commit()

    await store_verify_code(fake_redis, account["user_id"], _CODE)
    resp = await app_client.post(
        "/api/v1/auth/verify-email", json={"code": _CODE}, headers=account["headers"]
    )

    assert resp.status_code == 200
    assert await _balance(db_session, account["user_id"]) == balance
    assert await _bonus_rows(db_session) == 1
