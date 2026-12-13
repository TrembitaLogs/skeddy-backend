"""Overridden admin templates must point only at statics the installed sqladmin ships.

sqladmin renames and drops bundled files between releases (fontawesome.min.css became
fontawesome-all.min.css; popper/bootstrap went into tabler.min.js), and a stale path
is a silent 404 in the browser.
"""

import re
from pathlib import Path

import sqladmin

STATICS = Path(sqladmin.__file__).parent / "statics"
TEMPLATES = Path(__file__).parent.parent / "app" / "admin" / "templates"
STATIC_REF = re.compile(r"""url_for\(\s*['"]admin:statics['"]\s*,\s*path=['"]([^'"]+)['"]""")


def test_admin_templates_reference_existing_statics():
    refs = {
        (tpl.relative_to(TEMPLATES).as_posix(), path)
        for tpl in TEMPLATES.rglob("*.html")
        for path in STATIC_REF.findall(tpl.read_text())
    }
    assert refs, "no admin:statics references found; regex out of date?"
    missing = sorted(ref for ref in refs if not (STATICS / ref[1]).is_file())
    assert not missing, f"templates reference statics sqladmin does not ship: {missing}"
