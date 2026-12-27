"""scripts/export_accounts.sh with a stand-in for psql that prints the SQL it gets."""

import os
import subprocess

import pytest

FAKE_PSQL = """#!/bin/bash
sql="$(cat)"
case "$sql" in
  *information_schema*) echo "id, user_id, is_active" ;;
  *) printf '%s\\n' "$sql" ;;
esac
"""


@pytest.fixture
def export(tmp_path):
    psql = tmp_path / "psql"
    psql.write_text(FAKE_PSQL)
    psql.chmod(0o700)

    def run(addresses: str) -> subprocess.CompletedProcess:
        emails = tmp_path / "emails.txt"
        emails.write_bytes(addresses.encode())
        return subprocess.run(
            ["bash", "scripts/export_accounts.sh", str(emails)],
            env={**os.environ, "PSQL_CMD": str(psql)},
            capture_output=True,
            text=True,
            timeout=30,
        )

    return run


def test_only_outer_spaces_are_removed(export):
    ok = export(" \tOne@Example.com \r\n\ntwo@example.com")
    assert ok.returncode == 0, ok.stderr
    assert "email IN ('one@example.com','two@example.com')" in ok.stdout


@pytest.mark.parametrize("address", ["a b@example.com", "a\tb@example.com", "a\rb@example.com"])
def test_a_space_inside_an_address_is_an_error(export, address):
    refused = export(address + "\n")
    assert refused.returncode == 1
    assert "line 1 is not an email address" in refused.stderr
    assert refused.stdout == ""


def test_accounts_are_counted_in_the_exported_snapshot(export):
    sql = export("one@example.com\ntwo@example.com\n").stdout
    begin, check, copy = (sql.index(s) for s in ("BEGIN ISOLATION", "found <> 2", "COPY"))
    assert begin < check < copy


def test_search_is_exported_as_stopped(export):
    sql = export("one@example.com\n").stdout
    assert "COPY search_status (id, user_id, is_active) FROM stdin" in sql
    assert "SELECT id, user_id, false FROM search_status" in sql
