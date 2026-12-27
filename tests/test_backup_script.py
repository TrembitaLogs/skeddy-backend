"""scripts/backup-postgres.sh with stand-ins for pg_dump and aws; a folder plays the bucket."""

import json
import os
import subprocess
from datetime import UTC, datetime, timedelta

import pytest

pytestmark = pytest.mark.skipif(
    subprocess.run(["date", "-u", "-d", "@0"], capture_output=True).returncode != 0,
    reason="the script needs date -d of Linux",
)

# FAKE_DUMP=killed: the whole script dies in the middle of the dump
PG_DUMP = """#!/bin/sh
for a in "$@"; do case "$a" in --file=*) FILE="${a#--file=}" ;; esac; done
[ "$FAKE_DUMP" = killed ] && { echo du > "$FILE"; kill -9 $PPID; exit 1; }
echo dump > "$FILE"
"""
# FAKE_S3: "down" = every call fails, "loses" = an upload succeeds but nothing is stored,
# a file name = only the upload of this file fails
AWS = """#!/bin/sh
[ "$FAKE_S3" = down ] && { echo "Too Many Requests" >&2; exit 1; }
[ "$1" = --endpoint-url ] && shift 2
case "$1 $2" in
  "s3api list-objects-v2")
    for f in "$BUCKET"/*; do
      [ -f "$f" ] && printf 'backups/%s\\t%s\\n' "$(basename "$f")" "$(stat -c %s "$f")"
    done; exit 0 ;;
  "s3 cp")
    [ "$FAKE_S3" = "$(basename "$4")" ] && exit 1
    [ "$FAKE_S3" = loses ] || cp "$4" "$BUCKET/" ;;
  "s3 rm") rm "$BUCKET/$(basename "$4")" ;;
  *) exit 2 ;;
esac
"""


class Backup:
    def __init__(self, tmp_path):
        self.dir = tmp_path / "backups"
        self.bucket = tmp_path / "bucket"
        self.bin = tmp_path / "bin"
        for folder in (self.dir, self.bucket, self.bin):
            folder.mkdir()
        for name, text in (("pg_dump", PG_DUMP), ("aws", AWS)):
            (self.bin / name).write_text(text)
            (self.bin / name).chmod(0o700)

    def run(self, s3="up", code=0, **env):
        done = subprocess.run(
            ["sh", "scripts/backup-postgres.sh"],
            env={
                "PATH": f"{self.bin}:{os.environ['PATH']}",
                "BACKUP_DIR": str(self.dir),
                "BACKUP_RETENTION_DAYS": "7",
                "BACKUP_S3_BUCKET": "test",
                "BACKUP_S3_ENDPOINT": "http://s3.test",
                "BUCKET": str(self.bucket),
                "FAKE_S3": s3,
                **env,
            },
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert done.returncode == code, done.stderr
        return done.stdout

    def status(self):
        return json.loads((self.dir / ".last_backup_status").read_text())

    def local(self):
        return {f.name for f in self.dir.glob("*.dump")}

    def remote(self):
        return {f.name for f in self.bucket.iterdir()}

    def add(self, folder, days_ago):
        day = datetime.now(UTC) - timedelta(days=days_ago)
        name = f"skeddy_backup_{day:%Y%m%d}_010000.dump"
        (folder / name).write_text("dump\n")
        return name


@pytest.fixture
def backup(tmp_path):
    return Backup(tmp_path)


def test_uploaded_backup_is_ok(backup):
    backup.run()
    assert backup.status()["status"] == "ok"
    assert "error" not in backup.status()
    assert backup.remote() == backup.local() == {backup.status()["file"]}


@pytest.mark.parametrize("failure", ["down", "loses"])
def test_failed_upload_is_shown_and_repeated_without_a_new_dump(backup, failure):
    assert "S3 upload failed" in backup.run(failure)
    failed = backup.status()
    assert failed["status"] == "error"
    assert failed["error"].startswith("S3 upload failed")
    assert failed["file"] in backup.local()

    backup.run(failure)
    assert backup.status() == failed

    backup.run()
    assert backup.local() == backup.remote() == {failed["file"]}
    assert backup.status() == {k: v for k, v in failed.items() if k != "error"} | {"status": "ok"}


def test_missing_and_incomplete_copies_are_uploaded_again(backup):
    lost, cut = backup.add(backup.dir, 3), backup.add(backup.dir, 2)
    (backup.bucket / cut).write_text("du")
    backup.run()
    assert {lost, cut} < backup.remote()
    assert (backup.bucket / cut).read_text() == "dump\n"


def test_interrupted_dump_is_never_uploaded(backup):
    backup.run(code=-9, FAKE_DUMP="killed")
    assert backup.local() == set()
    parts = [f for f in backup.dir.iterdir() if f.is_file()]
    assert len(parts) == 1
    day_ago = datetime.now(UTC).timestamp() - 2 * 86400
    stale = backup.dir / "skeddy_backup_20260101_010000.dump.tmp"
    parts[0].rename(stale)
    os.utime(stale, (day_ago, day_ago))

    backup.run()
    assert backup.remote() == backup.local() == {backup.status()["file"]}
    assert not stale.exists()


def test_one_bad_file_does_not_block_the_others(backup):
    bad, good = backup.add(backup.dir, 3), backup.add(backup.dir, 2)
    assert f"not in the bucket after the upload: {bad}" in backup.run(bad)
    assert backup.remote() == {good, backup.status()["file"]}
    assert backup.status()["status"] == "error"


def test_lost_dump_does_not_become_ok(backup):
    backup.run("down")
    failed = backup.status()
    (backup.dir / failed["file"]).unlink()
    backup.run()
    assert backup.status() == failed


def test_old_remote_copies_go_only_after_a_good_upload(backup):
    old = backup.add(backup.bucket, 20)
    backup.run("loses")
    assert old in backup.remote()
    backup.run()
    assert old not in backup.remote()


def test_without_a_bucket_nothing_is_uploaded(backup):
    backup.run("down", BACKUP_S3_BUCKET="")
    assert backup.status()["status"] == "ok"
