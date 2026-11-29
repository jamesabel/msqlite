"""All tests in this module are AI-generated (Claude Code); its private helpers and constants are covered by this note."""

import sqlite3

import pytest

from msqlite import Database
from test_msqlite.paths import get_temp_dir

STEPS = [
    (1, "CREATE TABLE things(id INTEGER PRIMARY KEY, name TEXT);"),
    (2, "ALTER TABLE things ADD COLUMN color TEXT; CREATE INDEX things_color ON things(color);"),
]


def _fresh_db_path(name: str):
    db_path = get_temp_dir() / f"{name}.sqlite"
    for suffix in ("", "-wal", "-shm"):
        (db_path.parent / (db_path.name + suffix)).unlink(missing_ok=True)
    return db_path


def _columns(db: Database, table: str) -> list[str]:
    with db.read() as tx:
        return [row[1] for row in tx.execute(f"PRAGMA table_info({table})").fetchall()]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_migrate():
    db_path = _fresh_db_path("test_migrate")
    with Database(db_path) as db:
        assert db.migrate(STEPS) == 2
        assert _columns(db, "things") == ["id", "name", "color"]
        assert db.migrate(STEPS) == 2  # idempotent: nothing to do
        with db.read() as tx:
            assert tx.execute("PRAGMA user_version").fetchone() == (2,)
        assert db.migrate([*STEPS, (3, "ALTER TABLE things ADD COLUMN year INTEGER;")]) == 3
        assert _columns(db, "things") == ["id", "name", "color", "year"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_migrate_partial_start():
    db_path = _fresh_db_path("test_migrate_partial")
    with Database(db_path) as db:
        assert db.migrate(STEPS[:1]) == 1
        assert db.migrate(STEPS) == 2
        assert _columns(db, "things") == ["id", "name", "color"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_migrate_failed_step_is_rolled_back():
    db_path = _fresh_db_path("test_migrate_failed")
    with Database(db_path) as db:
        assert db.migrate(STEPS[:1]) == 1
        with pytest.raises(sqlite3.OperationalError):
            db.migrate([*STEPS, (3, "CREATE TABLE ok(x); THIS IS NOT SQL;")])
        with db.read() as tx:
            assert tx.execute("PRAGMA user_version").fetchone() == (1,)  # steps 2 and 3 ran in one transaction that rolled back
            tables = {row[0] for row in tx.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert tables == {"things"}
        assert _columns(db, "things") == ["id", "name"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_migrate_rejects_bad_versions():
    db_path = _fresh_db_path("test_migrate_bad_versions")
    with Database(db_path) as db:
        with pytest.raises(ValueError):
            db.migrate([(0, "SELECT 1;")])
        with pytest.raises(ValueError):
            db.migrate([(2, "SELECT 1;"), (1, "SELECT 1;")])
        with pytest.raises(ValueError):
            db.migrate([(1, "SELECT 1;"), (1, "SELECT 1;")])
        assert db.migrate([]) == 0


LIBRARY_STEPS = [
    (1, "CREATE TABLE library_rows(id INTEGER PRIMARY KEY, stamp TEXT);"),
    (2, "ALTER TABLE library_rows ADD COLUMN dirty INTEGER;"),
]


def _named_versions(db: Database) -> dict[str, int]:
    with db.read() as tx:
        return dict(tx.execute("SELECT name, version FROM msqlite_migrations").fetchall())


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_migrate_named_is_independent_of_user_version():
    # a library migrates its own tables in an application's database without touching the application's user_version
    db_path = _fresh_db_path("test_migrate_named")
    with Database(db_path) as db:
        assert db.migrate(STEPS) == 2  # the application
        assert db.migrate(LIBRARY_STEPS[:1], name="library") == 1
        with db.read() as tx:
            assert tx.execute("PRAGMA user_version").fetchone() == (2,)
        assert _named_versions(db) == {"library": 1}

        assert db.migrate([*STEPS, (3, "ALTER TABLE things ADD COLUMN year INTEGER;")]) == 3  # the application moves on
        assert _named_versions(db) == {"library": 1}
        assert db.migrate(LIBRARY_STEPS, name="library") == 2  # and so does the library
        assert db.migrate(LIBRARY_STEPS, name="library") == 2  # idempotent: nothing to do
        with db.read() as tx:
            assert tx.execute("PRAGMA user_version").fetchone() == (3,)
        assert _columns(db, "library_rows") == ["id", "stamp", "dirty"]
        assert _columns(db, "things") == ["id", "name", "color", "year"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_migrate_names_are_independent_of_each_other():
    db_path = _fresh_db_path("test_migrate_names")
    with Database(db_path) as db:
        assert db.migrate([(1, "CREATE TABLE a(x);"), (2, "CREATE TABLE a2(x);")], name="a") == 2
        assert db.migrate([(1, "CREATE TABLE b(x);")], name="b") == 1  # version 1 of "b" is not skipped because "a" is at 2
        assert _named_versions(db) == {"a": 2, "b": 1}
        assert db.migrate([], name="c") == 0  # nothing has run for "c"
        with db.read() as tx:
            assert tx.execute("PRAGMA user_version").fetchone() == (0,)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_migrate_named_failed_step_is_rolled_back():
    db_path = _fresh_db_path("test_migrate_named_failed")
    with Database(db_path) as db:
        with pytest.raises(sqlite3.OperationalError):
            db.migrate([*LIBRARY_STEPS, (3, "CREATE TABLE ok(x); THIS IS NOT SQL;")], name="library")
        with db.read() as tx:
            tables = {row[0] for row in tx.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert tables == set()  # the version table was made in the transaction that rolled back, with every step

        assert db.migrate(LIBRARY_STEPS[:1], name="library") == 1
        with pytest.raises(sqlite3.OperationalError):
            db.migrate([*LIBRARY_STEPS, (3, "THIS IS NOT SQL;")], name="library")
        assert _named_versions(db) == {"library": 1}  # step 2 rolled back with step 3
        assert _columns(db, "library_rows") == ["id", "stamp"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_migrate_rejects_an_empty_name():
    db_path = _fresh_db_path("test_migrate_empty_name")
    with Database(db_path) as db:
        with pytest.raises(ValueError):
            db.migrate(LIBRARY_STEPS, name="")
        with db.read() as tx:
            assert tx.execute("SELECT count(*) FROM sqlite_master").fetchone() == (0,)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("name", [" ", "library ", " library", "\tlibrary", "library\n"])
def test_migrate_rejects_a_name_with_surrounding_whitespace(name):
    # a stray space would otherwise silently start a second set of migrations
    db_path = _fresh_db_path("test_migrate_whitespace_name")
    with Database(db_path) as db:
        with pytest.raises(ValueError):
            db.migrate(LIBRARY_STEPS, name=name)
        with db.read() as tx:
            assert tx.execute("SELECT count(*) FROM sqlite_master").fetchone() == (0,)
        assert db.migrate(LIBRARY_STEPS, name="my library") == 2  # whitespace inside a name is fine


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_migrate_named_without_steps_to_run_creates_nothing():
    # asking for a name's version is a query: the version table is made only when a named step runs
    db_path = _fresh_db_path("test_migrate_named_noop")
    with Database(db_path) as db:
        assert db.migrate([], name="library") == 0
        with db.read() as tx:
            assert tx.execute("SELECT count(*) FROM sqlite_master").fetchone() == (0,)
        assert db.migrate(LIBRARY_STEPS, name="library") == 2
        assert db.migrate([], name="library") == 2
        assert db.migrate([], name="other") == 0  # the table exists now, but "other" has no row
        assert _named_versions(db) == {"library": 2}
