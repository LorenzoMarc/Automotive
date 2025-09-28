from sqlalchemy import Column, Integer, String, Float, DateTime, Index
from sqlalchemy.ext.declarative import declarative_base

Base = declarative_base()

class CANMessageTable(Base):
    __tablename__ = 'can_messages'
    
    id = Column(Integer, primary_key=True)
    timestamp = Column(DateTime, nullable=False)
    can_id = Column(Integer, nullable=False)
    data = Column(String, nullable=False)
    message_type = Column(String)
    
    # Indici per ottimizzare le query temporali e di ID
    __table_args__ = (
        Index('ix_can_messages_timestamp', 'timestamp'),
        Index('ix_can_messages_can_id', 'can_id'),
    )

class DBCMessageTable(Base):
    __tablename__ = 'dbc_messages'
    
    id = Column(Integer, primary_key=True)
    msg_id = Column(Integer, nullable=False)
    msg_name = Column(String, nullable=False)
    signals = Column(String, nullable=False)  # JSON string
    
    __table_args__ = (
        Index('ix_dbc_messages_msg_id', 'msg_id'),
    )

class DLTMessageTable(Base):
    __tablename__ = 'dlt_messages'
    
    id = Column(Integer, primary_key=True)
    timestamp = Column(DateTime, nullable=False)
    ecu_id = Column(String, nullable=False)
    app_id = Column(String, nullable=False)
    data = Column(String)
    
    __table_args__ = (
        Index('ix_dlt_messages_timestamp', 'timestamp'),
        Index('ix_dlt_messages_ecu_id', 'ecu_id'),
    )

# Vista per aggregare dati CAN per Grafana
can_messages_stats_view = """
CREATE OR REPLACE VIEW can_messages_stats AS
SELECT 
    date_trunc('minute', timestamp) as time_bucket,
    can_id,
    message_type,
    count(*) as message_count
FROM can_messages 
GROUP BY time_bucket, can_id, message_type
ORDER BY time_bucket DESC;
"""

# Vista per analisi DLT per Grafana
dlt_messages_stats_view = """
CREATE OR REPLACE VIEW dlt_messages_stats AS
SELECT 
    date_trunc('minute', timestamp) as time_bucket,
    ecu_id,
    app_id,
    count(*) as message_count
FROM dlt_messages
GROUP BY time_bucket, ecu_id, app_id
ORDER BY time_bucket DESC;
"""