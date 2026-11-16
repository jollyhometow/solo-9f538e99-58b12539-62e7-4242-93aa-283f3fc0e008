"""Database layer: connection pool, schema management and low-level DDL helpers.

The application is the sole manager of the database schema
(``app.release_records`` and ``app.uc_tasks``).
"""
from __future__ import annotations

import os
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

# Object names created by this application always carry this prefix so that
# cleanup can never touch pre-existing indexes/constraints.
NAME_PREFIX = "uc_task_"
SCHEMA = "app"
TABLE = "release_records"
QUALIFIED_TABLE = f"{SCHEMA}.{TABLE}"

ACTIVE_STATES = ("pending", "running")


def dsn() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://ucapp:ucapp@localhost:5432/ucdb",
    )


def connect() -> psycopg.Connection:
    """Single autocommit connection (DDL such as CREATE INDEX CONCURRENTLY
    cannot run inside a transaction block)."""
    conn = psycopg.connect(dsn(), autocommit=True, row_factory=dict_row)
    return conn


def create_pool(min_size: int = 1, max_size: int = 10) -> ConnectionPool:
    # keepalives so a vanished database peer is detected promptly
    return ConnectionPool(
        dsn(),
        min_size=min_size,
        max_size=max_size,
        kwargs={
            "autocommit": True,
            "row_factory": dict_row,
            "keepalives": 1,
            "keepalives_idle": 10,
        },
    )


def init_schema(pool: psycopg.ConnectionPool) -> None:
    """Idempotent schema bootstrap. Only this application manages the schema."""
    with pool.connection() as conn:
        conn.execute(f'CREATE SCHEMA IF NOT EXISTS {SCHEMA}')
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {QUALIFIED_TABLE} (
                id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                service_name text        NOT NULL,
                version      text        NOT NULL,
                note         text,
                created_at   timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA}.uc_tasks (
                id             uuid PRIMARY KEY,
                target_schema  text NOT NULL,
                target_table   text NOT NULL,
                key_columns    text[] NOT NULL,
                status         text NOT NULL CHECK
                                 (status IN ('pending','running','succeeded',
                                             'failed','cancelled')),
                cancel_requested boolean NOT NULL DEFAULT false,
                phase          text NOT NULL DEFAULT 'init',
                details        jsonb NOT NULL DEFAULT '{{}}'::jsonb,
                error          text,
                created_at     timestamptz NOT NULL DEFAULT now(),
                updated_at     timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        # updated_at maintenance
        conn.execute(
            """
            CREATE OR REPLACE FUNCTION app.set_updated_at() RETURNS trigger
            LANGUAGE plpgsql AS $$
            BEGIN NEW.updated_at = now(); RETURN NEW; END $$
            """
        )
        conn.execute(
            """
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_trigger
                               WHERE tgname = 'uc_tasks_set_updated_at') THEN
                    CREATE TRIGGER uc_tasks_set_updated_at
                        BEFORE UPDATE ON app.uc_tasks
                        FOR EACH ROW EXECUTE FUNCTION app.set_updated_at();
                END IF;
            END $$
            """
        )
        # At most one unfinished task per target table. Succeeded/failed/
        # cancelled rows are terminal and excluded, so a new task may start.
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS ux_uc_tasks_one_active
                ON app.uc_tasks (target_schema, target_table)
                WHERE status IN ('pending','running')
            """
        )


# ---------------------------------------------------------------- catalog --

def index_exists(
    conn: psycopg.Connection, index_name: str, constraint_name: str | None = None
) -> bool:
    names = [index_name]
    if constraint_name:
        names.append(constraint_name)
    return conn.execute(
        "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relname = ANY(%s) AND c.relkind = 'i'",
        (SCHEMA, names),
    ).fetchone() is not None


def index_is_valid(
    conn: psycopg.Connection, index_name: str, constraint_name: str | None = None
) -> bool:
    """Note: after ``ADD CONSTRAINT ... USING INDEX`` PostgreSQL renames the
    index to the constraint name, so accept either name."""
    names = [index_name]
    if constraint_name:
        names.append(constraint_name)
    row = conn.execute(
        "SELECT i.indisvalid AS valid, i.indisready AS ready "
        "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relname = ANY(%s)",
        (SCHEMA, names),
    ).fetchone()
    return bool(row and row["valid"] and row["ready"])


def constraint_exists(conn: psycopg.Connection, constraint_name: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM pg_constraint con JOIN pg_namespace n ON n.oid = con.connamespace "
        "WHERE n.nspname = %s AND con.conname = %s",
        (SCHEMA, constraint_name),
    ).fetchone() is not None


def find_backend_pid(conn: psycopg.Connection, app_name: str) -> int | None:
    row = conn.execute(
        "SELECT pid FROM pg_stat_activity "
        "WHERE application_name = %s AND pid <> pg_backend_pid()",
        (app_name,),
    ).fetchone()
    return None if row is None else int(row["pid"])


def terminate_backend(conn: psycopg.Connection, pid: int) -> None:
    # gentle cancel first, hard terminate as fallback
    conn.execute("SELECT pg_cancel_backend(%s)", (pid,))


def hard_terminate_backend(conn: psycopg.Connection, pid: int) -> None:
    conn.execute("SELECT pg_terminate_backend(%s)", (pid,))


def index_build_progress(conn: psycopg.Connection, pid: int) -> dict[str, Any]:
    """Progress of CREATE INDEX CONCURRENTLY from pg_stat_progress_create_index."""
    row = conn.execute(
        """
        SELECT phase, tuples_done, tuples_total, lockers_total, lockers_done,
               blocks_total, blocks_done, partitions_total, partitions_done
        FROM pg_stat_progress_create_index WHERE pid = %s
        """,
        (pid,),
    ).fetchone()
    return dict(row) if row else {}


# -------------------------------------------------------------------- DDL --

def run_ddl(
    conn: psycopg.Connection,
    sql: str,
    params: tuple = (),
    lock_timeout_ms: int = 2000,
    attempts: int = 30,
) -> None:
    """Run DDL that may need a short strong lock, retrying on lock timeout.

    CREATE INDEX CONCURRENTLY itself never takes a strong lock and is expected
    to be passed with ``attempts=1``; the retry loop mainly serves
    ALTER TABLE ... ATTACH/ADD CONSTRAINT and DROP INDEX CONCURRENTLY.
    """
    last_err: Exception | None = None
    for _ in range(max(1, attempts)):
        try:
            conn.execute(f"SET lock_timeout = {int(lock_timeout_ms)}")
            conn.execute(sql, params)
            return
        except psycopg.errors.LockNotAvailable as exc:
            last_err = exc
    raise last_err  # type: ignore[misc]


def drop_index_safely(conn: psycopg.Connection, index_name: str) -> None:
    """Drop an index owned by this task. Never touches indexes backing a
    constraint or indexes outside our naming scheme."""
    if not index_name.startswith(NAME_PREFIX):
        raise RuntimeError(f"refuse to drop non-task index {index_name}")
    if not index_exists(conn, index_name):
        return
    if constraint_backed(conn, index_name):
        # Backing a constraint -> constraint is the real artifact; do not drop.
        return
    try:
        run_ddl(conn, f"DROP INDEX CONCURRENTLY {SCHEMA}.{index_name}")
    except psycopg.errors.ObjectInUse:
        run_ddl(conn, f"DROP INDEX {SCHEMA}.{index_name}")


def constraint_backed(conn: psycopg.Connection, index_name: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM pg_constraint con "
        "JOIN pg_class c ON c.oid = con.conindid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relname = %s",
        (SCHEMA, index_name),
    ).fetchone() is not None
