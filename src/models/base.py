from abc import ABC, abstractmethod
from typing import Dict, Any, List
from datetime import datetime

class BaseModel(ABC):
    """Base model interface for all data models"""
    
    @abstractmethod
    def to_dict(self) -> Dict[str, Any]:
        """Convert model to dictionary for serialization"""
        pass
    
    @abstractmethod
    def validate(self) -> bool:
        """Validate model data"""
        pass

class CANMessage(BaseModel):
    def __init__(self, timestamp: datetime, can_id: int, data: bytes, msg_name: str = None):
        self.timestamp = timestamp
        self.can_id = can_id
        self.data = data
        self.msg_name = msg_name
        
    def to_dict(self) -> Dict[str, Any]:
        return {
            'timestamp': self.timestamp.isoformat(),
            'can_id': self.can_id,
            'data': self.data.hex(),
            'msg_name': self.msg_name
        }
        
    def validate(self) -> bool:
        return (
            isinstance(self.timestamp, datetime) and
            isinstance(self.can_id, int) and
            isinstance(self.data, bytes)
        )

class DBCMessage(BaseModel):
    def __init__(self, msg_id: int, msg_name: str, signals: List[Dict[str, Any]]):
        self.msg_id = msg_id
        self.msg_name = msg_name
        self.signals = signals
        
    def to_dict(self) -> Dict[str, Any]:
        return {
            'msg_id': self.msg_id,
            'msg_name': self.msg_name,
            'signals': self.signals
        }
        
    def validate(self) -> bool:
        return (
            isinstance(self.msg_id, int) and
            isinstance(self.msg_name, str) and
            isinstance(self.signals, list)
        )

class DLTMessage(BaseModel):
    def __init__(self, timestamp: datetime, ecu_id: str, app_id: str, data: str):
        self.timestamp = timestamp
        self.ecu_id = ecu_id
        self.app_id = app_id
        self.data = data
        
    def to_dict(self) -> Dict[str, Any]:
        return {
            'timestamp': self.timestamp.isoformat(),
            'ecu_id': self.ecu_id,
            'app_id': self.app_id,
            'data': self.data
        }
        
    def validate(self) -> bool:
        return (
            isinstance(self.timestamp, datetime) and
            isinstance(self.ecu_id, str) and
            isinstance(self.app_id, str)
        )