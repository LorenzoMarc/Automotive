from dataclasses import dataclass
from pathlib import Path
from typing import Optional
from functools import lru_cache
import os

@dataclass
class DatabaseConfig:
    host: str
    port: int
    database: str
    user: str
    password: str
    
    @classmethod
    def from_env(cls):
        return cls(
            host=os.getenv("DB_HOST", "localhost"),
            port=int(os.getenv("DB_PORT", "5432")),
            database=os.getenv("DB_NAME", "automotive"),
            user=os.getenv("DB_USER", "admin"),
            password=os.getenv("DB_PASSWORD", "admin")
        )

@dataclass
class AppConfig:
    db: DatabaseConfig
    log_level: str
    output_dir: Path
    debug: bool = False
    
    @classmethod
    @lru_cache
    def get_instance(cls) -> 'AppConfig':
        """Singleton pattern implementation"""
        return cls(
            db=DatabaseConfig.from_env(),
            log_level=os.getenv("LOG_LEVEL", "INFO"),
            output_dir=Path(os.getenv("OUTPUT_DIR", "./output")),
            debug=bool(os.getenv("DEBUG", False))
        )