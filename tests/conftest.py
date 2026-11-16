"""Pytest fixtures: a real PostgreSQL via pgserver + FastAPI TestClient."""
from __future__ import annotations

import os
import time

import pgserver
import psycopg
import pytest
from fastapi.testclient import TestClient


@pytest.fixture(scope="session")
def pg(tmp_path_factory):
    pgdata = tmp_path_factory.mktemp("pgdata")
    proc = pgserver.PostgresServer(pgdata, cleanup_mode="stop")
    dsn = proc.get_uri()

    # speed up the test cluster; restart durability is exercised at the
    # application-reconcile level rather than via crash recovery.
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("ALTER SYSTEM SET fsync = off")
        c.execute("ALTER SYSTEM SET synchronous_commit = off")
        c.execute("ALTER SYSTEM SET full_page_writes = off")
        c.execute("ALTER SYSTEM SET max_connections = 60")
        c.execute("SELECT pg_reload_conf()")

    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            with psycopg.connect(dsn, connect_timeout=2) as c:
                c.execute("SELECT 1")
            break
        except Exception:
            time.sleep(0.3)

    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("DROP ROLE IF EXISTS ucapp")
        c.execute("CREATE ROLE ucapp LOGIN PASSWORD 'ucapp' SUPERUSER")
        c.execute("DROP DATABASE IF EXISTS ucdb")
        c.execute("CREATE DATABASE ucdb OWNER ucapp")

    # pgserver listens on a Unix socket; swap the role and database in its URI
    app_dsn = proc.get_uri("ucdb").replace("postgres:@", "ucapp:ucapp@", 1)
    os.environ["DATABASE_URL"] = app_dsn
    yield app_dsn
    proc.cleanup()


@pytest.fixture()
def client(pg):
    # fresh app import per test so lifespan/reconcile re-runs
    import importlib

    import app.main as main
    importlib.reload(main)
    with TestClient(main.app) as c:
        c.post("/api/admin/reset")
        yield c
    try:
        main.pool.close()
    except Exception:
        pass


def wait_terminal(client, task_id, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        d = client.get(f"/api/tasks/{task_id}/progress").json()
        if d["status"] not in ("pending", "running"):
            return d
        time.sleep(0.2)
    raise AssertionError("task did not finish in time")
