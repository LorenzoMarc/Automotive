# src/core/can/parser.py
from dataclasses import dataclass
from typing import List, Optional
import pandas as pd
from can import Message, ASCReader, BLFReader

@dataclass
class CANMessage:
    timestamp: float
    can_id: int
    data: bytes
    msg_name: Optional[str] = None
    signals: List[dict] = None

class CANParser:
    def __init__(self, dbc_files: List[str]):
        self.dbc_files = dbc_files
        self.dbc_handlers = self._load_dbc_files()

    def parse_log(self, log_file: str) -> pd.DataFrame:
        reader = self._get_reader(log_file)
        messages = []
        
        for msg in reader:
            can_msg = self._process_message(msg)
            if can_msg:
                messages.append(can_msg)
                
        return pd.DataFrame(messages)

    def _get_reader(self, log_file: str):
        if log_file.endswith('.asc'):
            return ASCReader(log_file)
        elif log_file.endswith('.blf'):
            return BLFReader(log_file)
        else:
            raise ValueError(f"Unsupported file format: {log_file}")