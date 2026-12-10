"""A recipient address gets a bounded number of system mails, whoever asks for them."""

from unittest.mock import AsyncMock, patch

from redis.exceptions import RedisError

from app.services.email_service import (
    send_email_change_code,
    send_password_reset_code,
    send_verification_code,
)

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


async def test_plus_tags_share_one_budget(fake_redis):
    """Run-4 C1: user+1@ and user+2@ reach one mailbox, so they spend one budget."""
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        for i in range(8):
            await send_email_change_code(f"Victim3+{i}@example.org", "123456", redis=fake_redis)

    assert send.await_count == 5


async def test_gmail_dot_variants_share_one_budget(fake_redis):
    """Gmail ignores dots and googlemail.com is the same service: one mailbox, one budget."""
    variants = ["v.ictim4", "vi.ctim4", "vic.tim4", "victim4", "v.i.ctim4", "victim.4"]
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        for i, local in enumerate(variants):
            domain = "googlemail.com" if i % 2 else "gmail.com"
            await send_email_change_code(f"{local}@{domain}", "123456", redis=fake_redis)

    assert send.await_count == 5


def test_dots_are_kept_outside_gmail():
    from app.services.email_service import mailbox_address

    assert mailbox_address("First.Last+x@Example.com") == "first.last@example.com"
    assert mailbox_address("f.l+x@GoogleMail.com") == "fl@gmail.com"


async def test_daily_cap_holds_after_the_hourly_window(fake_redis):
    address = "daily@example.org"
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        for _ in range(3):
            for _ in range(5):
                await send_email_change_code(address, "123456", redis=fake_redis)
            # The hourly window ends; the daily counter keeps going.
            await fake_redis.delete(f"mail_budget:unsolicited:3600:{address}")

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


async def test_register_resend_loop_cannot_flood_verification_codes(app_client):
    victim = "codes@example.org"
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        for _ in range(6):
            reg = await app_client.post(
                "/api/v1/auth/register", json={"email": victim, "password": _PASSWORD}
            )
            headers = {"Authorization": f"Bearer {reg.json()['access_token']}"}
            for _ in range(3):
                resp = await app_client.post("/api/v1/auth/resend-verification", headers=headers)
                assert resp.status_code == 200
            resp = await app_client.request(
                "DELETE", "/api/v1/auth/account", json={"password": _PASSWORD}, headers=headers
            )
            assert resp.status_code == 200

    # Higher than the unsolicited cap: one account can only ask for 3 per hour, and
    # a low cap would let two throwaway accounts block the real owner's code.
    codes = [c for c in send.call_args_list if c.args[0]["Subject"] != "Welcome to Skeddy"]
    assert len(codes) == 15


async def test_change_email_flood_does_not_block_verification_code(fake_redis):
    """Kinds have separate budgets: a stranger's change-email flood cannot use up the owner's."""
    address = "owner@example.org"
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock) as send:
        for _ in range(6):
            await send_email_change_code(address, "111111", redis=fake_redis)
        await send_verification_code(address, "222222", redis=fake_redis)

    assert any("222222" in c.args[0].get_content() for c in send.call_args_list)


async def test_budgeted_mail_without_redis_is_logged(caplog):
    """A call site that forgets Redis must not lose the cap silently."""
    with patch("app.services.email_service.aiosmtplib.send", new_callable=AsyncMock):
        await send_email_change_code("nobudget@example.org", "123456", redis=None)

    assert any(
        r.levelname == "ERROR" and "without its recipient budget" in r.getMessage()
        for r in caplog.records
    )
