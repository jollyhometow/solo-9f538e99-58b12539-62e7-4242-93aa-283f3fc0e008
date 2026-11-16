"""FastAPI application: task API, release-record writes, continuous-write demo."""
from __future__ import annotations

import itertools
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field

from . import db, tasks

pool: ConnectionPool | None = None


# ------------------------------------------------------- continuous writer --

class WriteSimulator:
    """Background thread that keeps inserting release records, proving that
    ordinary writes continue while the concurrent index is being built."""

    def __init__(self) -> None:
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._counter = itertools.count(1)
        self.ok = 0
        self.rejected = 0
        self.errors = 0
        self.running = False

    def start(self, interval: float) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self.running = True
            self._thread = threading.Thread(
                target=self._loop, args=(interval,), daemon=True,
                name="release-writer",
            )
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        with self._lock:
            self.running = False

    def status(self) -> dict:
        return {
            "running": self.running,
            "inserted_ok": self.ok,
            "rejected_duplicate": self.rejected,
            "errors": self.errors,
        }

    def _loop(self, interval: float) -> None:
        while not self._stop.is_set():
            n = next(self._counter)
            try:
                with pool.connection() as conn:
                    # version is unique per insert so the writer itself never
                    # violates the constraint; a fixed service keeps rows hot.
                    conn.execute(
                        f"INSERT INTO {db.QUALIFIED_TABLE}"
                        "(service_name, version, note) VALUES (%s,%s,%s)",
                        ("writer-svc", f"w-{n}-{uuid.uuid4().hex[:8]}",
                         "continuous write"),
                    )
                self.ok += 1
            except psycopg.errors.UniqueViolation:
                self.rejected += 1
            except Exception:
                self.errors += 1
            time.sleep(interval)


writer = WriteSimulator()


# -------------------------------------------------------------- lifespan ----

@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = db.create_pool()
    db.init_schema(pool)
    # After restart / reconnect: judge every unfinished task against the real
    # catalog before adopting or cleaning it. No task is blindly restarted.
    tasks.reconcile_on_startup(pool)
    yield
    writer.stop()
    pool.close()


app = FastAPI(title="在线唯一约束运维平台", lifespan=lifespan)


# ----------------------------------------------------------------- models ---

class StartTaskOut(BaseModel):
    task_id: uuid.UUID
    status: str
    index_name: str
    constraint_name: str
    key_columns: list[str]


class ReleaseIn(BaseModel):
    service_name: str = Field(min_length=1, max_length=200)
    version: str = Field(min_length=1, max_length=200)
    note: str | None = None


class SeedIn(BaseModel):
    rows: int = Field(default=200_000, ge=1, le=5_000_000)
    duplicates: int = Field(default=0, ge=0, le=100,
                            description="额外制造多少对重复 (service_name, version)")
    services: int = Field(default=20, ge=1, le=1000)


class WriterIn(BaseModel):
    interval_seconds: float = Field(default=0.05, gt=0, le=5)


# ------------------------------------------------------------- task routes --

@app.post("/api/tasks", response_model=StartTaskOut, status_code=201)
def start_task():
    with pool.connection() as conn:
        try:
            task = tasks.create_task(conn)
        except tasks.ConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
    tasks.start_worker(pool, task)
    return StartTaskOut(
        task_id=task["id"],
        status=task["status"],
        index_name=task["details"]["index_name"],
        constraint_name=task["details"]["constraint_name"],
        key_columns=task["details"]["key_columns"],
    )


@app.get("/api/tasks")
def get_tasks():
    with pool.connection() as conn:
        return tasks.list_tasks(conn)


@app.get("/api/tasks/{task_id}")
def get_task(task_id: uuid.UUID):
    with pool.connection() as conn:
        task = tasks.get_task(conn, task_id)
    if task is None:
        raise HTTPException(404, "任务不存在")
    return task


@app.get("/api/tasks/{task_id}/progress")
def task_progress(task_id: uuid.UUID):
    try:
        return tasks.progress(pool, task_id)
    except tasks.TaskError as exc:
        raise HTTPException(404, str(exc))


@app.post("/api/tasks/{task_id}/cancel")
def cancel_task(task_id: uuid.UUID):
    try:
        return tasks.request_cancel(pool, task_id)
    except tasks.TaskError as exc:
        raise HTTPException(404, str(exc))


# ---------------------------------------------------------- release routes --

@app.post("/api/releases", status_code=201)
def insert_release(rel: ReleaseIn):
    try:
        with pool.connection() as conn:
            row = conn.execute(
                f"INSERT INTO {db.QUALIFIED_TABLE}"
                "(service_name, version, note) VALUES (%s,%s,%s) RETURNING id",
                (rel.service_name, rel.version, rel.note),
            ).fetchone()
    except psycopg.errors.UniqueViolation as exc:
        raise HTTPException(
            status_code=409,
            detail=f"违反唯一约束：(service_name={rel.service_name!r}, "
                   f"version={rel.version!r}) 已存在",
        ) from exc
    return {"id": row["id"], **rel.model_dump()}


@app.get("/api/releases")
def list_releases(limit: int = 20):
    limit = min(max(limit, 1), 200)
    with pool.connection() as conn:
        rows = conn.execute(
            f"SELECT id, service_name, version, note, created_at "
            f"FROM {db.QUALIFIED_TABLE} ORDER BY id DESC LIMIT %s",
            (limit,),
        ).fetchall()
        total = conn.execute(
            f"SELECT count(*) AS n FROM {db.QUALIFIED_TABLE}"
        ).fetchone()["n"]
    return {"total": total, "items": [dict(r) for r in rows]}


@app.post("/api/admin/seed")
def seed_data(body: SeedIn):
    """Generate volume so CREATE INDEX CONCURRENTLY takes a visible amount of
    time, optionally injecting duplicate (service_name, version) pairs."""
    with pool.connection() as conn:
        conn.execute(
            f"""
            INSERT INTO {db.QUALIFIED_TABLE} (service_name, version, note)
            SELECT 'svc-' || (g %% %s),
                   'v-' || g,
                   'seed'
            FROM generate_series(1, %s) AS g
            """,
            (body.services, body.rows),
        )
        for i in range(body.duplicates):
            conn.execute(
                f"""
                INSERT INTO {db.QUALIFIED_TABLE} (service_name, version, note)
                SELECT service_name, version, 'duplicate'
                FROM {db.QUALIFIED_TABLE}
                WHERE note = 'seed'
                LIMIT 1
                """
            )
        total = conn.execute(
            f"SELECT count(*) AS n FROM {db.QUALIFIED_TABLE}"
        ).fetchone()["n"]
    return {"seeded_rows": body.rows, "duplicates_injected": body.duplicates,
            "total_rows": total}


@app.post("/api/admin/reset")
def reset_data():
    """Test-only: remove task artifacts and release rows managed by the app."""
    with pool.connection() as conn:
        # only artifacts attached to / living for the target table; never touch
        # the uc_tasks bookkeeping table itself
        for row in conn.execute(
            "SELECT con.conname FROM pg_constraint con "
            "JOIN pg_class c ON c.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'app' AND c.relname = 'release_records' "
            "AND con.conname LIKE %s",
            (f"{db.NAME_PREFIX}%",),
        ).fetchall():
            conn.execute(
                f"ALTER TABLE {db.QUALIFIED_TABLE} DROP CONSTRAINT {row['conname']}"
            )
        for row in conn.execute(
            "SELECT c.relname AS relname FROM pg_class c "
            "JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='app' AND c.relkind='i' "
            "AND c.relname LIKE 'uc_task_idx_%%'",
        ).fetchall():
            conn.execute(f"DROP INDEX IF EXISTS app.{row['relname']}")
        conn.execute(f"TRUNCATE {db.QUALIFIED_TABLE}")
        conn.execute("DELETE FROM app.uc_tasks")
    return {"reset": True}


# ----------------------------------------------------- writer demo routes ---

@app.post("/api/writer/start")
def writer_start(body: WriterIn):
    writer.start(body.interval_seconds)
    return writer.status()


@app.post("/api/writer/stop")
def writer_stop():
    writer.stop()
    return writer.status()


@app.get("/api/writer")
def writer_status():
    return writer.status()


@app.get("/api/health")
def health():
    with pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"status": "ok"}


# ---------------------------------------------------------------- frontend --

@app.get("/")
def index():
    return FileResponse(Path(__file__).parent / "static" / "index.html")
