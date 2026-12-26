import sys
import time
from collections import deque
from collections.abc import Generator
from contextlib import contextmanager
from types import TracebackType
from typing import Any, Self
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import app.db.models  # noqa: F401  (ensures ORM models register with Base.metadata)
from app.api import main, task_scheduler
from app.db.async_db import get_async_db
from app.db.base import Base
from app.workers import reaper


@compiles(JSONB, "sqlite")
def _compile_jsonb_sqlite(type_, compiler, **kw):
    return "JSON"


class FakeRedis:
    """In-memory synchronous Redis double covering list queue and lease keys."""

    def __init__(self) -> None:
        self.queues: dict[str, deque[str]] = {}
        self.store: dict[str, tuple[str, float | None]] = {}

    def _purge_if_expired(self, key: str) -> None:
        entry = self.store.get(key)
        if entry is None:
            return
        _, expires_at = entry
        if expires_at is not None and time.monotonic() >= expires_at:
            self.store.pop(key, None)

    def rpush(self, key: str, *values: Any) -> int:
        queue = self.queues.setdefault(key, deque())
        for value in values:
            queue.append(str(value))
        return len(queue)

    def brpop(self, keys: str | list[str] | tuple[str, ...], timeout: int = 0) -> tuple[str, str] | None:
        key_list = [keys] if isinstance(keys, str) else list(keys)
        for key in key_list:
            queue = self.queues.get(key)
            if queue:
                return (key, queue.pop())
        return None

    def set(self, key: str, value: Any, ex: float | None = None) -> bool:
        expires_at = (time.monotonic() + ex) if ex is not None else None
        self.store[key] = (str(value), expires_at)
        return True

    def expire(self, key: str, time_seconds: float) -> bool:
        self._purge_if_expired(key)
        entry = self.store.get(key)
        if entry is None:
            return False
        value, _ = entry
        self.store[key] = (value, time.monotonic() + time_seconds)
        return True

    def delete(self, *keys: str) -> int:
        removed = 0
        for key in keys:
            if key in self.store:
                self.store.pop(key, None)
                removed += 1
            if key in self.queues:
                self.queues.pop(key, None)
                removed += 1
        return removed

    def exists(self, *keys: str) -> int:
        count = 0
        for key in keys:
            self._purge_if_expired(key)
            if key in self.store or bool(self.queues.get(key)):
                count += 1
        return count


class FakeAsyncRedis:
    """Async adapter over FakeRedis so scheduler and sync worker/reaper share state."""

    def __init__(self, backend: FakeRedis) -> None:
        self._backend = backend

    async def rpush(self, key: str, *values: Any) -> int:
        return self._backend.rpush(key, *values)

    async def brpop(self, keys: str | list[str] | tuple[str, ...], timeout: int = 0) -> tuple[str, str] | None:
        return self._backend.brpop(keys, timeout=timeout)

    async def set(self, key: str, value: Any, ex: float | None = None) -> bool:
        return self._backend.set(key, value, ex=ex)

    async def expire(self, key: str, time_seconds: float) -> bool:
        return self._backend.expire(key, time_seconds)

    async def delete(self, *keys: str) -> int:
        return self._backend.delete(*keys)

    async def exists(self, *keys: str) -> int:
        return self._backend.exists(*keys)


class AsyncSessionAdapter:
    """Wraps a sync SQLAlchemy Session to satisfy AsyncSession calls in SQLite tests."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def add(self, instance: Any) -> None:
        # Matches SQLAlchemy AsyncSession.add(), which is synchronous.
        self._session.add(instance)

    async def flush(self, objects: Any = None) -> None:
        self._session.flush(objects=objects)

    async def refresh(self, instance: Any, attribute_names: Any = None, with_for_update: Any = None) -> None:
        self._session.refresh(instance, attribute_names=attribute_names, with_for_update=with_for_update)

    async def commit(self) -> None:
        self._session.commit()

    async def rollback(self) -> None:
        self._session.rollback()

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        return self._session.execute(statement, *args, **kwargs)

    async def get(self, entity: Any, ident: Any, **kwargs: Any) -> Any:
        return self._session.get(entity, ident, **kwargs)

    async def close(self) -> None:
        self._session.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()


class FakeStorageClient:
    """In-memory replacement for app.storage.StorageClient."""

    def __init__(self) -> None:
        self.objects: dict[str, dict[str, Any]] = {}
        self.bucket_name = "workflow-artifacts"

    def upload_task_output(self, workflow_id: int, task_name: str, data: dict[str, Any]) -> str:
        uri = f"s3://{self.bucket_name}/workflows/{workflow_id}/{task_name}_output.json"
        self.objects[uri] = dict(data)
        return uri

    def download_task_output(self, uri: str) -> dict[str, Any]:
        if uri not in self.objects:
            raise KeyError(f"Object not found in FakeStorageClient: {uri}")
        return dict(self.objects[uri])


def import_worker_module():
    """Import app.workers.worker safely without connecting to MinIO at import time."""
    if "app.workers.worker" in sys.modules:
        return sys.modules["app.workers.worker"]
    with patch("app.storage.StorageClient", return_value=MagicMock()):
        from app.workers import worker as worker_module
    return worker_module


@pytest.fixture()
def db_engine():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_sqlite_foreign_keys(dbapi_connection, connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(bind=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(bind=engine)
        engine.dispose()


@pytest.fixture()
def session_factory(db_engine):
    return sessionmaker(
        bind=db_engine,
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
    )


@pytest.fixture()
def sync_db(session_factory):
    @contextmanager
    def _get_sync_db() -> Generator[Session, None, None]:
        with session_factory() as session, session.begin():
            yield session

    return _get_sync_db


@pytest.fixture()
def fake_redis(monkeypatch) -> FakeRedis:
    backend = FakeRedis()
    async_backend = FakeAsyncRedis(backend)
    monkeypatch.setattr(task_scheduler, "redis_client", async_backend)
    monkeypatch.setattr(reaper, "redis_client", backend)
    return backend


@pytest.fixture()
def fake_storage() -> FakeStorageClient:
    return FakeStorageClient()


@pytest.fixture()
def client(session_factory, fake_redis) -> Generator[TestClient, None, None]:
    async def _override_get_async_db():
        sync_session = session_factory()
        adapter = AsyncSessionAdapter(sync_session)
        try:
            yield adapter
        finally:
            await adapter.close()

    main.app.dependency_overrides[get_async_db] = _override_get_async_db
    try:
        with TestClient(main.app) as test_client:
            yield test_client
    finally:
        main.app.dependency_overrides.pop(get_async_db, None)


@pytest.fixture()
def worker_module(monkeypatch, sync_db, fake_redis, fake_storage):
    worker = import_worker_module()
    monkeypatch.setattr(worker, "get_sync_db", sync_db)
    monkeypatch.setattr(worker, "redis_client", fake_redis)
    monkeypatch.setattr(worker, "storage", fake_storage)
    monkeypatch.setattr(worker.random, "randint", lambda a, b: 0)
    monkeypatch.setattr(worker.TaskLease, "_heartbeat", lambda self: None)
    return worker
