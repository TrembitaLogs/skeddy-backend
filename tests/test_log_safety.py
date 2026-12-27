"""User input must not reach the logs as query values or as lines of its own."""

import pytest
from pydantic import ValidationError

from app.database import engine
from app.schemas.credits import PurchaseRequest


def test_database_errors_do_not_print_query_values():
    assert engine.sync_engine.hide_parameters is True


@pytest.mark.parametrize("token", ['a\n{"level":"critical"}\nb', "a\rb", "a\x00b", "a\u2028b"])
def test_purchase_token_rejects_control_characters(token):
    with pytest.raises(ValidationError):
        PurchaseRequest(product_id="p", purchase_token=token)


def test_purchase_token_accepts_a_google_token():
    token = "abcdefghij.AO-J1Oz_0-9"
    assert PurchaseRequest(product_id="p", purchase_token=token).purchase_token == token
