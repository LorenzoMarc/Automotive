from abc import ABC, abstractmethod
from typing import List, TypeVar, Generic
from ..models.base import BaseModel

T = TypeVar('T', bound=BaseModel)

class BaseParser(ABC, Generic[T]):
    """Abstract base class for all parsers"""
    
    @abstractmethod
    def parse_file(self, file_path: str) -> List[T]:
        """Parse a file and return a list of model objects"""
        pass
    
    @abstractmethod
    def validate_file(self, file_path: str) -> bool:
        """Validate if the file can be parsed by this parser"""
        pass

class ParserFactory:
    """Factory for creating appropriate parser instances"""
    
    @staticmethod
    def create_parser(file_type: str) -> BaseParser:
        """Create a parser instance based on file type"""
        if file_type.lower().endswith('.dbc'):
            from .dbc_parser import DBCParser
            return DBCParser()
        elif file_type.lower().endswith(('.asc', '.blf')):
            from .can_parser import CANParser
            return CANParser()
        elif file_type.lower().endswith('.dlt'):
            from .dlt_parser import DLTParser
            return DLTParser()
        else:
            raise ValueError(f"Unsupported file type: {file_type}")