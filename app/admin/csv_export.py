"""CSV export that cannot carry spreadsheet formulas to the admin who opens it."""

import re
from decimal import Decimal
from typing import Any, ClassVar

from sqladmin import ModelView
from sqladmin.helpers import Writer, secure_filename, stream_to_csv
from starlette.requests import Request
from starlette.responses import StreamingResponse

# A cell starting with one of these is run as a formula by Excel / Sheets / LibreOffice.
_FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r")
# A sheet that splits on ; or tab (common list separators) starts a new cell there,
# quotes or not, so a formula mid-cell needs the same ' guard. So does one behind
# leading blanks or quotes, which a sheet may trim. Only whole runs of gap
# characters match (lookbehind + possessive), which keeps the scan linear.
_GAP_BEFORE_FORMULA = re.compile(r"(?<![\s\";])[\s\";]++(?=[=+\-@])")
_SEPARATOR = re.compile(r"[;\t\r\n]")


def _guard_split(match: re.Match[str]) -> str:
    gap = match[0]
    return gap + "'" if match.start() == 0 or _SEPARATOR.search(gap) else gap


def neutralise_cell(value: Any) -> str:
    """Prefix cells that start like a formula with ' (OWASP CSV injection advice).

    Checks str(value), so related objects and enums are covered too; only real
    numbers (such as -10) are left as they are.
    """
    text = str(value)
    if isinstance(value, (int, float, Decimal)):
        return text
    text = _GAP_BEFORE_FORMULA.sub(_guard_split, text)
    return "'" + text if text.startswith(_FORMULA_PREFIXES) else text


class SafeCsvModelView(ModelView):
    """Base for every admin model view: sqladmin itself writes cells verbatim."""

    # sqladmin loads all exported rows into memory, and its default is no limit.
    export_max_rows: ClassVar[int] = 20_000

    async def export_data(
        self, data: list[Any], export_type: str = "csv", request: Request | None = None
    ) -> StreamingResponse:
        if export_type != "csv":
            return await super().export_data(data, export_type=export_type, request=request)

        async def generate(writer: Writer) -> Any:
            yield writer.writerow(self._export_prop_names)
            for row in data:
                yield writer.writerow(
                    [
                        neutralise_cell(await self.get_prop_value(row, name))
                        for name in self._export_prop_names
                    ]
                )

        filename = secure_filename(self.get_export_name(export_type="csv"))
        return StreamingResponse(
            content=stream_to_csv(generate),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f"attachment;filename={filename}"},
        )
