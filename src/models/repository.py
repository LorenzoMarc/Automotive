from abc import ABC, abstractmethod
from typing import List, Optional, TypeVar, Generic
from sqlalchemy.orm import Session
from ..models.base import BaseModel

T = TypeVar('T', bound=BaseModel)

class BaseRepository(ABC, Generic[T]):
    """Base repository interface for database operations"""
    
    def __init__(self, session: Session):
        self.session = session
    
    @abstractmethod
    def get(self, id: int) -> Optional[T]:
        """Get a single entity by id"""
        pass
    
    @abstractmethod
    def get_all(self) -> List[T]:
        """Get all entities"""
        pass
    
    @abstractmethod
    def add(self, entity: T) -> T:
        """Add a new entity"""
        pass
    
    @abstractmethod
    def add_many(self, entities: List[T]) -> List[T]:
        """Add multiple entities"""
        pass
    
    @abstractmethod
    def update(self, entity: T) -> T:
        """Update an existing entity"""
        pass
    
    @abstractmethod
    def delete(self, id: int) -> bool:
        """Delete an entity"""
        pass
    
    @abstractmethod
    def get_by_timestamp_range(self, start_time: str, end_time: str) -> List[T]:
        """Get entities within a timestamp range"""
        pass