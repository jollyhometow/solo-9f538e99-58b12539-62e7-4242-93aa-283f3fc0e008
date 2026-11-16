"""End-to-end behaviour tests against a real PostgreSQL instance."""
from __future__ import annotations

import importlib
import time
import uuid

import psycopg
from fastapi.testclient import TestClient

from .conftest import wait_terminal


def test_full_success_and_constraint_enforced(client):
    client.post("/api/admin/seed", json={"rows": 2000})
    r = client.post("/api/tasks")
    assert r.status_code == 201
    task_id = r.json()["task_id"]

    final = wait_terminal(client, task_id)
    assert final["status"] == "succeeded", final
    assert final["catalog"]["constraint_exists"] is True
    assert final["catalog"]["index_valid"] is True

    # duplicate write now rejected by the real unique constraint
    client.post("/api/releases", json={"service_name": "s1", "version": "v1"})
    dup = client.post("/api/releases", json={"service_name": "s1", "version": "v1"})
    assert dup.status_code == 409
    # ordinary distinct writes keep working
    ok = client.post("/api/releases", json={"service_name": "s1", "version": "v2"})
    assert ok.status_code == 201


def test_duplicate_values_fail_and_leftover_index_cleaned(client):
    client.post("/api/admin/seed", json={"rows": 1000, "duplicates": 2})
    r = client.post("/api/tasks")
    task_id = r.json()["task_id"]
    final = wait_terminal(client, task_id)
    assert final["status"] == "failed", final
    assert "重复" in final["error"]
    # leftover index created by this task must be gone
    assert final["catalog"]["index_exists"] is False
    assert final["catalog"]["constraint_exists"] is False

    # no uc_task_* index left behind in the schema
    import app.db as db
    from psycopg.rows import dict_row
    with db.create_pool(min_size=1, max_size=2) as pool:
        with pool.connection() as conn:
            left = conn.execute(
                "SELECT count(*) AS n FROM pg_class c "
                "JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname='app' AND c.relkind='i' "
                "AND c.relname LIKE 'uc_task_idx_%'"
            ).fetchone()["n"]
    # only indexes created as build artifacts must be gone; the bookkeeping
    # table's own indexes (uc_tasks_pkey, ux_uc_tasks_*) stay untouched
    assert left == 0
    # writes still work (write rules untouched)
    assert client.post("/api/releases",
                       json={"service_name": "x", "version": "y"}).status_code == 201


def test_concurrent_active_task_rejected(client):
    client.post("/api/admin/seed", json={"rows": 300000})
    first = client.post("/api/tasks")
    assert first.status_code == 201
    second = client.post("/api/tasks")
    assert second.status_code == 409
    # cancel the first so it does not leak into other tests
    client.post(f"/api/tasks/{first.json()['task_id']}/cancel")
    wait_terminal(client, first.json()["task_id"])


def test_cancel_cleans_up_index(client):
    client.post("/api/admin/seed", json={"rows": 400000})
    task_id = client.post("/api/tasks").json()["task_id"]
    # wait until the build is actually running, then cancel
    deadline = time.time() + 20
    while time.time() < deadline:
        p = client.get(f"/api/tasks/{task_id}/progress").json()
        if p["index_build"].get("phase"):
            break
        time.sleep(0.1)
    r = client.post(f"/api/tasks/{task_id}/cancel")
    assert r.status_code == 200
    final = wait_terminal(client, task_id, timeout=40)
    assert final["status"] == "cancelled", final
    assert final["catalog"]["index_exists"] is False
    assert final["catalog"]["constraint_exists"] is False
    # a new task is allowed after the previous one is terminal
    assert client.post("/api/tasks").status_code == 201


def test_writes_continue_during_build(client):
    client.post("/api/admin/seed", json={"rows": 300000})
    task_id = client.post("/api/tasks").json()["task_id"]
    # write while the index is being built
    saw_running = False
    for _ in range(60):
        p = client.get(f"/api/tasks/{task_id}/progress").json()
        if p["status"] == "running":
            saw_running = True
        w = client.post("/api/releases",
                        json={"service_name": "live", "version": str(uuid.uuid4())})
        assert w.status_code == 201
        if p["status"] not in ("pending", "running"):
            break
        time.sleep(0.15)
    assert saw_running
    final = wait_terminal(client, task_id)
    assert final["status"] == "succeeded"


def _list_task_indexes(dsn):
    with psycopg.connect(dsn, autocommit=True) as conn:
        return [r[0] for r in conn.execute(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='app' AND c.relkind='i' AND c.relname LIKE 'uc_task_idx_%'"
        ).fetchall()]


def test_restart_mid_build_reconciles_and_succeeds(client, pg):
    client.post("/api/admin/seed", json={"rows": 500000})
    task_id = client.post("/api/tasks").json()["task_id"]

    # wait until CREATE INDEX CONCURRENTLY is visibly in progress
    deadline = time.time() + 20
    while time.time() < deadline:
        p = client.get(f"/api/tasks/{task_id}/progress").json()
        if p["index_build"].get("phase"):
            break
        time.sleep(0.1)

    # simulate application restart: drop in-memory workers and re-run startup
    import app.main as main
    import app.tasks as tasks
    main.pool.close()
    # old worker threads die with their closed connections
    time.sleep(1.0)
    importlib.reload(tasks)
    importlib.reload(main)
    with TestClient(main.app) as c2:
        # exactly the same single task row; no duplicate task created
        rows = c2.get("/api/tasks").json()
        assert len(rows) == 1
        assert str(rows[0]["id"]) == task_id
        final = wait_terminal(c2, task_id, timeout=90)
        assert final["status"] == "succeeded", final
        assert final["catalog"]["constraint_exists"] is True
    main.pool.close()


def test_restart_after_constraint_effective_marks_succeeded(client, pg):
    # Drive a task to success, then flip the row back to running to emulate a
    # crash between constraint creation and the status update.
    client.post("/api/admin/seed", json={"rows": 1000})
    task_id = client.post("/api/tasks").json()["task_id"]
    final = wait_terminal(client, task_id)
    assert final["status"] == "succeeded"

    import app.main as main
    with main.pool.connection() as conn:
        conn.execute(
            "UPDATE app.uc_tasks SET status='running' WHERE id=%s", (task_id,))
        constraint = final["details"]["constraint_name"]
        assert conn.execute(
            "SELECT 1 FROM pg_constraint con JOIN pg_namespace n ON n.oid=con.connamespace "
            "WHERE n.nspname='app' AND con.conname=%s", (constraint,)).fetchone()

    main.pool.close()
    time.sleep(0.5)
    import app.tasks as tasks
    import app.main as m2
    importlib.reload(tasks)
    importlib.reload(m2)
    with TestClient(m2.app) as c2:
        d = c2.get(f"/api/tasks/{task_id}").json()
        assert d["status"] == "succeeded"
        assert d["phase"] == "constraint_attached"
    m2.pool.close()


def test_recover_from_invalid_index_on_restart(client, pg):
    """An INVALID leftover (duplicate appeared mid-build or the build was
    interrupted) must be dropped on restart and the task re-driven; with the
    duplicates still present it ends failed with no artifact left behind."""
    import importlib

    import app.main as main
    client.post("/api/admin/seed", json={"rows": 2000, "duplicates": 1})
    task_id = client.post("/api/tasks").json()["task_id"]
    final = wait_terminal(client, task_id)
    assert final["status"] == "failed"

    # now emulate an interrupted build: reset the task to running and leave an
    # INVALID unique index behind under its task-specific name
    detail = final["details"]
    with main.pool.connection() as conn:
        conn.execute(
            f"CREATE INDEX {detail['index_name']} ON app.release_records"
            "(service_name, version)"
        )
        conn.execute(
            "UPDATE app.uc_tasks SET status='running', phase='create_index_concurrently',"
            "cancel_requested=false, error=NULL WHERE id=%s",
            (task_id,),
        )
        # mark the index invalid to reproduce a failed concurrent build
        conn.execute(
            "UPDATE pg_index SET indisvalid=false "
            "WHERE indexrelid = %s::regclass",
            (f"app.{detail['index_name']}",),
        )

    main.pool.close()
    time.sleep(0.5)
    import app.tasks as tasks
    import app.main as m2
    importlib.reload(tasks)
    importlib.reload(m2)
    with TestClient(m2.app) as c2:
        final2 = wait_terminal(c2, task_id, timeout=60)
        assert final2["status"] == "failed"
        assert final2["catalog"]["index_exists"] is False
        assert final2["catalog"]["constraint_exists"] is False
    m2.pool.close()


def test_cancel_completion_interleave_db_wins(client, pg):
    """If a cancel request arrives but the constraint already became effective
    in the database, the actual DB result wins: task is succeeded and the
    constraint is preserved."""
    import importlib

    import app.main as main
    client.post("/api/admin/seed", json={"rows": 1000})
    task_id = client.post("/api/tasks").json()["task_id"]
    final = wait_terminal(client, task_id)
    assert final["status"] == "succeeded"
    constraint = final["details"]["constraint_name"]

    # flip back to running with a pending cancel, constraint still in catalog
    with main.pool.connection() as conn:
        conn.execute(
            "UPDATE app.uc_tasks SET status='running', cancel_requested=true, "
            "error=NULL WHERE id=%s",
            (task_id,),
        )

    main.pool.close()
    time.sleep(0.5)
    import app.tasks as tasks
    import app.main as m2
    importlib.reload(tasks)
    importlib.reload(m2)
    with TestClient(m2.app) as c2:
        d = c2.get(f"/api/tasks/{task_id}").json()
        assert d["status"] == "succeeded"
        p = c2.get(f"/api/tasks/{task_id}/progress").json()
        assert p["catalog"]["constraint_exists"] is True
        assert p["catalog"]["index_valid"] is True
    m2.pool.close()


def test_preexisting_index_is_never_dropped(client, pg):
    import app.main as main
    # create an unrelated index directly (simulating a pre-existing artifact)
    with main.pool.connection() as conn:
        conn.execute("CREATE INDEX IF NOT EXISTS keep_me_idx ON app.release_records(note)")
    client.post("/api/admin/seed", json={"rows": 500, "duplicates": 1})
    task_id = client.post("/api/tasks").json()["task_id"]
    final = wait_terminal(client, task_id)
    assert final["status"] == "failed"
    with main.pool.connection() as conn:
        kept = conn.execute(
            "SELECT 1 AS ok FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='app' AND c.relname='keep_me_idx'"
        ).fetchone()
    assert kept is not None
