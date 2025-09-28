from typing import List, Optional
from sqlalchemy import and_
from datetime import datetime
from ..models.base import CANMessage
from ..models.repository import BaseRepository
from ..database.schema import CANMessageTable

class CANRepository(BaseRepository[CANMessage]):
    """Repository for CAN messages"""
    
    def get(self, id: int) -> Optional[CANMessage]:
        record = self.session.query(CANMessageTable).filter(
            CANMessageTable.id == id
        ).first()
        return self._to_model(record) if record else None
    
    def get_all(self) -> List[CANMessage]:
        records = self.session.query(CANMessageTable).all()
        return [self._to_model(record) for record in records]
    
    def add(self, entity: CANMessage) -> CANMessage:
        record = self._to_record(entity)
        self.session.add(record)
        self.session.commit()
        return self._to_model(record)
    
    def add_many(self, entities: List[CANMessage]) -> List[CANMessage]:
        records = [self._to_record(entity) for entity in entities]
        self.session.bulk_save_objects(records)
        self.session.commit()
        return entities
    
    def update(self, entity: CANMessage) -> CANMessage:
        record = self._to_record(entity)
        self.session.merge(record)
        self.session.commit()
        return entity
    
    def delete(self, id: int) -> bool:
        result = self.session.query(CANMessageTable).filter(
            CANMessageTable.id == id
        ).delete()
        self.session.commit()
        return result > 0
    
    def get_by_timestamp_range(self, start_time: str, end_time: str) -> List[CANMessage]:
        records = self.session.query(CANMessageTable).filter(
            and_(
                CANMessageTable.timestamp >= start_time,
                CANMessageTable.timestamp <= end_time
            )
        ).all()
        return [self._to_model(record) for record in records]
    
    def _to_model(self, record: CANMessageTable) -> CANMessage:
        """Convert database record to model"""
        return CANMessage(
            timestamp=record.timestamp,
            can_id=record.can_id,
            data=bytes.fromhex(record.data),
            msg_name=record.message_type
        )
    
    def _to_record(self, entity: CANMessage) -> CANMessageTable:
        """Convert model to database record"""
        return CANMessageTable(
            timestamp=entity.timestamp,
            can_id=entity.can_id,
            data=entity.data.hex(),
            message_type=entity.msg_name
        )