"""Unique-constraint build tasks: state machine, worker, recovery reconciliation.

Design points
-------------
* ``CREATE INDEX CONCURRENTLY`` builds the unique index while ordinary
  read/write traffic on the table keeps working.
* Only when the index is ``indisvalid`` do we attach it as a real unique
  constraint (``ALTER TABLE ... ADD CONSTRAINT ... UNIQUE USING INDEX``).
* On duplicate values, cancellation or any failure the leftover index created
  by this task is dropped before the task is marked terminal. Pre-existing
  indexes and write rules (triggers/rules) are never modified.
* Progress and outcome are always reconciled against the *actual* database
  catalog, so an app restart / lost connection never starts a second build and
  recognises a constraint that already became effective.
"""
from __future__ import annotations

import json
import threading
import time
import uuid
from dataclasses import dataclass

import psycopg

from . import db

KEY_COLUMNS = ("service_name", "version")


class TaskError(Exception):
    """Task-level failure carrying a user-facing message."""


class ConflictError(TaskError):
    """Another active task already exists for the table (HTTP 409)."""


@dataclass
class WorkerHandle:
    thread: threading.Thread
    cancel_event: threading.Event
    app_name: str


# task_id -> WorkerHandle (in-process only; rebuilt during reconcile on restart)
_workers: dict[str, WorkerHandle] = {}
_workers_lock = threading.Lock()


# ------------------------------------------------------------- task state --

def _update_task(conn: psycopg.Connection, task_id: uuid.UUID, **fields) -> None:
    if not fields:
        return
    assignments = ", ".join(f"{k} = %s" for k in fields)
    values = list(fields.values()) + [task_id]
    conn.execute(
        f"UPDATE app.uc_tasks SET {assignments} WHERE id = %s", values
    )


def get_task(conn: psycopg.Connection, task_id: uuid.UUID) -> dict | None:
    row = conn.execute(
        "SELECT * FROM app.uc_tasks WHERE id = %s", (task_id,)
    ).fetchone()
    return _row_to_dict(row)


def list_tasks(conn: psycopg.Connection) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM app.uc_tasks ORDER BY created_at DESC"
    ).fetchall()
    return [_row_to_dict(r) for r in rows]


def _row_to_dict(row) -> dict | None:
    if row is None:
        return None
    d = dict(row)
    if isinstance(d.get("details"), str):
        d["details"] = json.loads(d["details"])
    return d


def create_task(conn: psycopg.Connection) -> dict:
    task_id = uuid.uuid4()
    token = task_id.hex[:12]
    index_name = f"{db.NAME_PREFIX}idx_{token}"
    constraint_name = f"{db.NAME_PREFIX}uq_{token}"
    try:
        conn.execute(
            """
            INSERT INTO app.uc_tasks
                (id, target_schema, target_table, key_columns, status,
                 phase, details)
            VALUES (%s, %s, %s, %s, 'pending', 'init', %s)
            """,
            (
                task_id,
                db.SCHEMA,
                db.TABLE,
                list(KEY_COLUMNS),
                json.dumps(
                    {
                        "index_name": index_name,
                        "constraint_name": constraint_name,
                        "key_columns": list(KEY_COLUMNS),
                    }
                ),
            ),
        )
    except psycopg.errors.UniqueViolation as exc:
        raise ConflictError(
            "该表已有进行中的唯一约束任务，同一表同时只受理一个任务"
        ) from exc
    task = get_task(conn, task_id)
    assert task is not None
    return task


def start_worker(pool: psycopg.ConnectionPool, task: dict) -> None:
    """Spawn (or adopt) a worker thread for an active task."""
    task_id = task["id"]
    with _workers_lock:
        existing = _workers.get(str(task_id))
        if existing and existing.thread.is_alive():
            return
        cancel_event = threading.Event()
        if task.get("cancel_requested"):
            cancel_event.set()
        app_name = f"uc-builder-{str(task_id)[:8]}"
        t = threading.Thread(
            target=_worker_main,
            args=(pool, task_id, cancel_event, app_name),
            name=f"uc-worker-{task_id}",
            daemon=True,
        )
        _workers[str(task_id)] = WorkerHandle(t, cancel_event, app_name)
    t.start()


# ---------------------------------------------------------------- worker --

def _worker_main(
    pool: psycopg.ConnectionPool,
    task_id: uuid.UUID,
    cancel_event: threading.Event,
    app_name: str,
) -> None:
    conn = None
    try:
        conn = db.connect()
        conn.execute(
            psycopg.sql.SQL("SET application_name = {}").format(
                psycopg.sql.Literal(app_name)
            )
        )
        _run_task(pool, conn, task_id, cancel_event, app_name)
    except Exception as exc:  # pragma: no cover - defensive net
        try:
            with pool.connection() as c:
                task = get_task(c, task_id)
                if task and task["status"] in db.ACTIVE_STATES:
                    _fail_and_cleanup(c, task, f"worker 异常: {exc!r}")
        except Exception:
            pass
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        with _workers_lock:
            _workers.pop(str(task_id), None)


def _run_task(
    pool: psycopg.ConnectionPool,
    conn: psycopg.Connection,
    task_id: uuid.UUID,
    cancel_event: threading.Event,
    app_name: str,
) -> None:
    task = get_task(conn, task_id)
    if task is None or task["status"] not in db.ACTIVE_STATES:
        return
    index_name = task["details"]["index_name"]
    constraint_name = task["details"]["constraint_name"]

    _update_task(conn, task_id, status="running", phase="precheck")

    # 1) If a previous incarnation already made the constraint effective,
    #    recognise that result instead of rebuilding anything.
    if db.constraint_exists(conn, constraint_name):
        _update_task(
            conn, task_id, status="succeeded", phase="constraint_attached",
            details={**task["details"], "recovered": "constraint already existed"},
            error=None,
        )
        return

    if cancel_event.is_set():
        _cancel_and_cleanup(conn, task)
        return

    # 2) Fast-fail on duplicates we can detect before building.
    dup = _find_duplicate(conn)
    if dup:
        _fail_and_cleanup(
            conn, task,
            f"存在重复的 (service_name, version)={dup!r}，无法建立唯一约束",
        )
        return

    # 3) Build the unique index concurrently (online).
    if not db.index_exists(conn, index_name, constraint_name):
        _update_task(conn, task_id, phase="create_index_concurrently")
        try:
            # lock_timeout must not fire during the long concurrent build
            db.run_ddl(
                conn,
                f"CREATE UNIQUE INDEX CONCURRENTLY {index_name} "
                f"ON {db.QUALIFIED_TABLE} ({', '.join(KEY_COLUMNS)})",
                lock_timeout_ms=0,
                attempts=1,
            )
        except psycopg.errors.QueryCanceled as exc:
            task = get_task(conn, task_id)
            if cancel_event.is_set() or task["cancel_requested"]:
                _cancel_and_cleanup(conn, task)
                return
            _fail_and_cleanup(conn, task, f"索引构建被中断: {exc!r}")
            return
        except psycopg.errors.UniqueViolation as exc:
            task = get_task(conn, task_id)
            _fail_and_cleanup(
                conn, task, f"构建期间发现重复键，唯一约束无法生效: {exc.diag.message_primary}"
            )
            return
        except Exception as exc:
            task = get_task(conn, task_id)
            _fail_and_cleanup(conn, task, f"CREATE INDEX CONCURRENTLY 失败: {exc!r}")
            return

    # Re-read actual catalog state — cancellation may have raced with success.
    task = get_task(conn, task_id)
    if task["status"] not in db.ACTIVE_STATES:
        return

    if not db.index_exists(conn, index_name, constraint_name):
        _fail_and_cleanup(conn, task, "索引构建结束但目录中不存在该索引")
        return

    if not db.index_is_valid(conn, index_name, constraint_name):
        # INVALID index: duplicate values appeared while building (or it was
        # interrupted). The task cannot succeed; remove our leftover index.
        if cancel_event.is_set() or task["cancel_requested"]:
            _cancel_and_cleanup(conn, task)
        else:
            _fail_and_cleanup(conn, task, "索引为 INVALID（构建期间出现重复值或被中断）")
        return

    if cancel_event.is_set():
        # Index valid but constraint not attached and user asked to cancel:
        # remove the build artifact per the cleanup requirement.
        _cancel_and_cleanup(conn, task)
        return

    # 4) Attach the valid unique index as a constraint.
    _update_task(conn, task_id, phase="attach_constraint")
    try:
        db.run_ddl(
            conn,
            f"ALTER TABLE {db.QUALIFIED_TABLE} "
            f"ADD CONSTRAINT {constraint_name} UNIQUE USING INDEX {index_name}",
        )
    except psycopg.errors.LockNotAvailable:
        _fail_and_cleanup(conn, task, "等待表锁超时，约束挂接失败")
        return
    except Exception as exc:
        _fail_and_cleanup(conn, task, f"约束挂接失败: {exc!r}")
        return

    # 5) Success is reported only after the constraint is really in the catalog.
    if not db.constraint_exists(conn, constraint_name):
        _fail_and_cleanup(conn, task, "挂接语句返回但约束未在目录中出现")
        return

    _update_task(
        conn, task_id, status="succeeded", phase="constraint_attached", error=None
    )


def _find_duplicate(conn: psycopg.Connection) -> tuple | None:
    row = conn.execute(
        f"""
        SELECT service_name AS service_name, version AS version
        FROM {db.QUALIFIED_TABLE}
        GROUP BY service_name, version
        HAVING count(*) > 1
        LIMIT 1
        """
    ).fetchone()
    return None if row is None else (row["service_name"], row["version"])


def _cancel_and_cleanup(conn: psycopg.Connection, task: dict) -> None:
    index_name = task["details"]["index_name"]
    constraint_name = task["details"]["constraint_name"]
    if not db.constraint_exists(conn, constraint_name):
        db.drop_index_safely(conn, index_name)
    _update_task(
        conn, task["id"], status="cancelled", phase="cleaned_up",
        error=None,
    )


def _fail_and_cleanup(conn: psycopg.Connection, task: dict, error: str) -> None:
    index_name = task["details"]["index_name"]
    constraint_name = task["details"]["constraint_name"]
    # A constraint that did become effective means the real DB outcome is
    # success — never tear it down.
    if db.constraint_exists(conn, constraint_name):
        _update_task(
            conn, task["id"], status="succeeded", phase="constraint_attached",
            error=None,
        )
        return
    db.drop_index_safely(conn, index_name)
    _update_task(
        conn, task["id"], status="failed", phase="cleaned_up", error=error
    )


# ------------------------------------------------------------- cancellation --

def request_cancel(pool: psycopg.ConnectionPool, task_id: uuid.UUID) -> dict:
    with pool.connection() as conn:
        task = get_task(conn, task_id)
        if task is None:
            raise TaskError("任务不存在")
        if task["status"] not in db.ACTIVE_STATES:
            return task
        conn.execute(
            "UPDATE app.uc_tasks SET cancel_requested = true WHERE id = %s",
            (task_id,),
        )

    handle = None
    with _workers_lock:
        handle = _workers.get(str(task_id))
        if handle:
            handle.cancel_event.set()

    with pool.connection() as conn:
        task = get_task(conn, task_id)
        # If the build SQL is currently running on a backend, interrupt it.
        pid = db.find_backend_pid(conn, handle.app_name) if handle else None
        if pid is not None:
            db.terminate_backend(conn, pid)  # gentle: QueryCanceled
    if pid is not None:
        # give the gentle cancel a moment, then hard-terminate if it is stuck
        deadline = time.time() + 2.0
        with pool.connection() as conn:
            while time.time() < deadline:
                if db.find_backend_pid(conn, handle.app_name) is None:
                    pid = None
                    break
                time.sleep(0.1)
            if pid is not None:
                db.hard_terminate_backend(conn, pid)
    with pool.connection() as conn:
        task = get_task(conn, task_id)
    return task


# -------------------------------------------------------------- progress ---

def progress(pool: psycopg.ConnectionPool, task_id: uuid.UUID) -> dict:
    with pool.connection() as conn:
        task = get_task(conn, task_id)
        if task is None:
            raise TaskError("任务不存在")
        index_name = task["details"]["index_name"]
        constraint_name = task["details"]["constraint_name"]
        catalog = {
            "index_exists": db.index_exists(conn, index_name, constraint_name),
            "index_valid": (
                db.index_is_valid(conn, index_name, constraint_name)
                if db.index_exists(conn, index_name, constraint_name)
                else False
            ),
            "constraint_exists": db.constraint_exists(conn, constraint_name),
        }
        handle = _workers.get(str(task_id))
        build = {}
        if handle:
            pid = db.find_backend_pid(conn, handle.app_name)
            if pid is not None:
                build = db.index_build_progress(conn, pid)
                build["backend_pid"] = pid
    return {**task, "catalog": catalog, "index_build": build}


# ------------------------------------------------------------- reconcile ---

def reconcile_on_startup(pool: psycopg.ConnectionPool) -> list[dict]:
    """Adopt/clean unfinished tasks after an app restart or DB reconnect.

    Decisions are driven by the actual database catalog, never by the
    in-memory state of the previous process.
    """
    recovered: list[dict] = []
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT * FROM app.uc_tasks WHERE status = ANY(%s) ORDER BY created_at",
            (list(db.ACTIVE_STATES),),
        ).fetchall()
        active_tasks = [_row_to_dict(r) for r in rows]

    for task in active_tasks:
        with pool.connection() as conn:
            task = get_task(conn, task["id"])
            index_name = task["details"]["index_name"]
            constraint_name = task["details"]["constraint_name"]
            idx_exists = db.index_exists(conn, index_name, constraint_name)
            idx_valid = idx_exists and db.index_is_valid(
                conn, index_name, constraint_name
            )
            con_exists = db.constraint_exists(conn, constraint_name)
            backend_pid = db.find_backend_pid(
                conn, f"uc-builder-{str(task['id'])[:8]}"
            )

            if con_exists:
                # Constraint already effective: original operation succeeded.
                _update_task(
                    conn, task["id"], status="succeeded",
                    phase="constraint_attached", error=None,
                )
                recovered.append(get_task(conn, task["id"]))
                continue

            if backend_pid is not None:
                # The original CREATE INDEX CONCURRENTLY is still executing in
                # the database. Adopt it: watcher resumes as soon as it ends.
                pass
            elif task["cancel_requested"]:
                if idx_exists and not idx_valid:
                    db.drop_index_safely(conn, index_name)
                elif idx_exists and idx_valid:
                    db.drop_index_safely(conn, index_name)
                _update_task(
                    conn, task["id"], status="cancelled", phase="cleaned_up"
                )
                recovered.append(get_task(conn, task["id"]))
                continue
            elif idx_exists and idx_valid:
                # Build finished before the crash; only the attach is missing.
                # The worker will skip straight to ALTER TABLE ... USING INDEX.
                pass
            elif idx_exists and not idx_valid:
                # Interrupted/duplicate -> invalid leftover; restart the attempt
                # after removing it (still the same task, no duplicate start).
                db.drop_index_safely(conn, index_name)
            # else: nothing built yet; worker starts the build fresh.

            task = get_task(conn, task["id"])
        # A worker re-attaches to this exact task id; no new row is inserted.
        start_worker(pool, task)
        recovered.append(task)
    return recovered
