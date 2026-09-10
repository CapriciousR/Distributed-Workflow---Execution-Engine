from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, Session
from contextlib import contextmanager
from typing import Generator
import os

SYNC_DATABASE_URL = os.getenv("SYNC_DB_URL", "postgresql+psycopg2://dev_user:dev_password@localhost:5432/dev_db")

sync_engine = create_engine(
    SYNC_DATABASE_URL,
    echo=False,
    pool_size=10,
    max_overflow=5
)

SyncSessionLocal = sessionmaker(
    bind=sync_engine,
    autocommit=False,
    autoflush=False
)

# Context manager for synchronous worker functions
@contextmanager
def get_sync_db() -> Generator[Session, None, None]:
    with SyncSessionLocal() as session:
        with session.begin():
            yield session