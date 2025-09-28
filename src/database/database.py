from sqlalchemy import Column, Integer, String, Float, DateTime
from sqlalchemy.ext.declarative import declarative_base

Base = declarative_base()

class CANMessage(Base):
    __tablename__ = 'can_messages'
    
    id = Column(Integer, primary_key=True)
    timestamp = Column(Float, nullable=False)
    can_id = Column(Integer, nullable=False)
    data = Column(String, nullable=False)
    message_type = Column(String)
    
class DLTMessage(Base):
    __tablename__ = 'dlt_messages'
    
    id = Column(Integer, primary_key=True)
    timestamp = Column(DateTime, nullable=False)
    ecuid = Column(String, nullable=False)
    payload = Column(String)