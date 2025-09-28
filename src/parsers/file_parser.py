import cantools
import pandas as pd
from can import Message, ASCReader, BLFReader
from datetime import datetime
from typing import List, Tuple

class FileParser:
    """Basic parser for CAN and DBC files"""
    
    @staticmethod
    def parse_can_file(file_path: str) -> pd.DataFrame:
        """Parse CAN log file (.asc or .blf)"""
        ext = file_path.split('.')[-1].lower()
        
        if ext not in ['asc', 'blf']:
            raise ValueError(f"Unsupported file format: {ext}")
        
        # Initialize reader based on file type
        reader = ASCReader(file_path) if ext == 'asc' else BLFReader(file_path)
        
        messages = []
        for msg in reader:
            messages.append({
                'timestamp': datetime.fromtimestamp(msg.timestamp),
                'can_id': msg.arbitration_id,
                'data': msg.data.hex(),
                'msg_name': None  # Will be filled later using DBC
            })
        res = pd.DataFrame(messages)
        res.to_csv('parsed_can_messages.csv', index=False)  # Example of saving to CSV
        return res
    
    @staticmethod
    def parse_dbc_file(file_path: str) -> pd.DataFrame:
        """Parse DBC file and extract signal information"""
        db = cantools.db.load_file(file_path)
        
        signals = []
        for message in db.messages:
            for signal in message.signals:
                signals.append({
                    'msg_id': message.frame_id,
                    'msg_name': message.name,
                    'signal_name': signal.name,
                    'start_bit': signal.start,
                    'length': signal.length,
                    'scale_factor': signal.scale,
                    'offset_value': signal.offset,
                    'min_value': signal.minimum if signal.minimum is not None else float('-inf'),
                    'max_value': signal.maximum if signal.maximum is not None else float('inf'),
                    'unit': signal.unit if signal.unit else ''
                })
        
        return pd.DataFrame(signals)
    
    @staticmethod
    def validate_file_size(file_path: str, max_size_mb: int = 700) -> bool:
        """Check if file size is within limits"""
        import os
        size_mb = os.path.getsize(file_path) / (1024 * 1024)
        return size_mb <= max_size_mb