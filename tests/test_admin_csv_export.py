"""Admin CSV exports must not hand spreadsheet formulas to the admin who opens them."""

import csv
import io
import uuid

import pytest
from sqladmin import ModelView

import app.main  # noqa: F401  (imports every admin view)
from app.admin.csv_export import SafeCsvModelView
from app.admin.purchase_order import PurchaseOrderAdmin
from app.models.purchase_order import PurchaseOrder


async def _export_rows(view: ModelView, rows: list) -> list[list[str]]:
    response = await view.export_data(rows, export_type="csv")
    body = b"".join([chunk async for chunk in response.body_iterator]).decode()
    return list(csv.reader(io.StringIO(body)))


def _order(token: str) -> PurchaseOrder:
    return PurchaseOrder(
        id=uuid.uuid4(),
        user_id=uuid.uuid4(),
        product_id="credits_10",
        purchase_token=token,
        credits_amount=-10,
        status="FAILED",
    )


@pytest.mark.parametrize(
    "token",
    ["=1+2", '+HYPERLINK("https://x.test","x")', "-2+3", "@SUM(1,1)", "\t=1", "\r=1"],
)
async def test_formula_cells_are_neutralised(token):
    header, row = await _export_rows(PurchaseOrderAdmin(), [_order(token)])

    assert row[header.index("purchase_token")] == "'" + token


async def test_plain_text_and_numbers_are_unchanged():
    header, row = await _export_rows(PurchaseOrderAdmin(), [_order("abc-token")])

    assert row[header.index("purchase_token")] == "abc-token"
    # Negative numbers are numbers, not formulas: keep them usable in the sheet.
    assert row[header.index("credits_amount")] == "-10"


def _all_subclasses(cls: type) -> list[type]:
    return [sub for direct in cls.__subclasses__() for sub in (direct, *_all_subclasses(direct))]


def test_every_exporting_admin_view_is_safe():
    views = [
        cls
        for cls in _all_subclasses(ModelView)
        if cls.__module__.startswith("app.admin")
        and getattr(cls, "model", None)
        and cls.can_export
    ]

    assert len(views) > 5, "admin views not found"
    unsafe = [
        cls.__name__
        for cls in views
        if not issubclass(cls, SafeCsvModelView)
        # An override or the pretty exporter would bypass the neutralisation.
        or cls.export_data is not SafeCsvModelView.export_data
        or cls.use_pretty_export
    ]
    assert unsafe == []


class _Related:
    """Stands in for a relationship / enum value whose str() is user-controlled."""

    def __str__(self) -> str:
        return '=HYPERLINK("https://x.test")'


def test_non_text_values_are_neutralised_by_their_str():
    from decimal import Decimal

    from app.admin.csv_export import neutralise_cell

    assert neutralise_cell(_Related()) == "'" + str(_Related())
    assert neutralise_cell(-10) == "-10"
    assert neutralise_cell(Decimal("-1.5")) == "-1.5"
    assert neutralise_cell(-0.5) == "-0.5"
