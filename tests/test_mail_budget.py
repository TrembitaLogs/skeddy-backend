"""A recipient address gets a bounded number of system mails, whoever asks for them."""

from unittest.mock import AsyncMock, patch

from redis.exceptions import RedisError

from app.services.email_service import send_email_change_code, send_password_reset_code

_PASSWORD = "securePass1"


def _sent_to(send_mock: AsyncMock, address: str) -> int:
    return sum(
        1 for call in send_mock.call_args_list if call.args[0]["To"].lower() == address.lower()
    )


async def test_register_delete_loop_cannot_flood_one_address(app_client):
    victim = "victim@example.org"
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        for i in range(8):
            # Case variants address the same mailbox.
            email = victim if i % 2 else victim.upper()
            reg = await app_client.post(
                "/api/v1/auth/register", json={"email": email, "password": _PASSWORD}
            )
            assert reg.status_code == 201
            resp = await app_client.request(
                "DELETE",
                "/api/v1/auth/account",
                json={"password": _PASSWORD},
                headers={"Authorization": f"Bearer {reg.json()['access_token']}"},
            )
            assert resp.status_code == 200

    assert _sent_to(send, victim) == 5


async def test_change_email_fan_in_is_capped(app_client):
    victim = "victim2@example.org"
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        for i in range(4):
            reg = await app_client.post(
                "/api/v1/auth/register",
                json={"email": f"sender{i}@example.com", "password": _PASSWORD},
            )
            headers = {"Authorization": f"Bearer {reg.json()['access_token']}"}
            for _ in range(2):
                resp = await app_client.post(
                    "/api/v1/auth/change-email",
                    json={"new_email": victim, "password": _PASSWORD},
                    headers=headers,
                )
                assert resp.status_code == 200

    assert _sent_to(send, victim) == 5


async def test_daily_cap_holds_after_the_hourly_window(fake_redis):
    address = "daily@example.org"
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        for _ in range(3):
            for _ in range(5):
                await send_email_change_code(address, "123456", redis=fake_redis)
            # The hourly window ends; the daily counter keeps going.
            await fake_redis.delete(f"mail_budget:3600:{address}")

    assert _sent_to(send, address) == 10


async def test_redis_error_does_not_block_mail(fake_redis, monkeypatch):
    """A Redis outage must not stop mail."""
    monkeypatch.setattr(fake_redis, "incr", AsyncMock(side_effect=RedisError("down")))
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        await send_email_change_code("user@example.org", "123456", redis=fake_redis)

    assert _sent_to(send, "user@example.org") == 1


async def test_spent_budget_does_not_block_password_reset(app_client, fake_redis):
    """Recovery mail must not be blockable by someone flooding the address."""
    victim = "recover@example.org"
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        for _ in range(6):
            await send_email_change_code(victim, "123456", redis=fake_redis)
        await send_password_reset_code(victim, "654321", redis=fake_redis)

    reset_mails = [c for c in send.call_args_list if "654321" in c.args[0].get_content()]
    assert len(reset_mails) == 1
