# src/database/operations.py
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from contextlib import contextmanager
from typing import Generator

class DatabaseManager:
    def __init__(self, config: DatabaseConfig):
        self.config = config
        self.engine = self._create_engine()
        self.Session = sessionmaker(bind=self.engine)

    def _create_engine(self):
        return create_engine(
            f'postgresql://{self.config.user}:{self.config.password}@'
            f'{self.config.host}:{self.config.port}/{self.config.database}'
        )

    @contextmanager
    def session_scope(self) -> Generator:
        session = self.Session()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()