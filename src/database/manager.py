import pandas as pd
from sqlalchemy import create_engine, text
from datetime import datetime

class DatabaseManager:
    """Simple database manager for prototype"""
    
    def __init__(self, host="localhost", port="5432", 
                 dbname="postgres", user="postgres", password="admin"):
        self.connection_string = f"postgresql://{user}:{password}@{host}:{port}/{dbname}"
        self.engine = create_engine(self.connection_string)
        
    def create_tables(self):
        """Create required tables if they don't exist"""
        create_can_table = """
        CREATE TABLE IF NOT EXISTS can_messages (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP NOT NULL,
            can_id INTEGER NOT NULL,
            data TEXT NOT NULL,
            msg_name TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX IF NOT EXISTS idx_can_messages_timestamp ON can_messages(timestamp);
        """
        
        create_dbc_table = """
        CREATE TABLE IF NOT EXISTS dbc_signals (
            id SERIAL PRIMARY KEY,
            msg_id INTEGER NOT NULL,
            msg_name TEXT NOT NULL,
            signal_name TEXT NOT NULL,
            start_bit INTEGER NOT NULL,
            length INTEGER NOT NULL,
            scale_factor FLOAT NOT NULL,
            offset_value FLOAT NOT NULL,
            min_value FLOAT,
            max_value FLOAT,
            unit TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX IF NOT EXISTS idx_dbc_signals_msg_id ON dbc_signals(msg_id);
        """
        
        with self.engine.connect() as conn:
            conn.execute(text(create_can_table))
            conn.execute(text(create_dbc_table))
            conn.commit()
    
    def save_can_messages(self, df: pd.DataFrame):
        """Save CAN messages to database"""
        df.to_sql('can_messages', self.engine, if_exists='append', index=False)
    
    def save_dbc_signals(self, df: pd.DataFrame):
        """Save DBC signals to database"""
        df.to_sql('dbc_signals', self.engine, if_exists='append', index=False)
    
    def test_connection(self) -> bool:
        """Test database connection"""
        try:
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
                return True
        except Exception as e:
            print(f"Database connection error: {e}")
            return False