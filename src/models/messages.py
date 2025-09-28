from dataclasses import dataclass
from datetime import datetime
from typing import Optional

@dataclass
class CANMessage:
    """Basic CAN message model"""
    timestamp: datetime
    can_id: int
    data: bytes
    msg_name: Optional[str] = None
    
@dataclass
class DBCSignal:
    """DBC signal definition"""
    name: str
    start_bit: int
    length: int
    scale: float
    offset: float
    min_value: float
    max_value: float
    unit: str