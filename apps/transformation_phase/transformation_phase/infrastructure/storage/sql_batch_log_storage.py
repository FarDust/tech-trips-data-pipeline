from pandas import read_sql
from sqlalchemy import Column, MetaData, String, Table, inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError
from transformation_phase.domain.entities.log_data import LogData
from transformation_phase.domain.ports.log_storage import LogStorage
from transformation_phase.infrastructure.storage.shared.base_storage import (
    AbstractStorage,
)


class SQLBatchLogStorage(AbstractStorage[LogData], LogStorage):
    """Storage class for output files."""

    def __init__(self, engine: Engine, table="batch_log") -> None:
        self.engine = engine
        self.table = table
        self.columns = ["batch_hash", "source"]
        if not inspect(self.engine).has_table(self.table):
            metadata = MetaData()
            Table(
                self.table,
                metadata,
                Column(self.columns[0], String(32), primary_key=True),
                Column(self.columns[1], String(64), primary_key=True),
            )
            metadata.create_all(engine)

    def create(self, entity: LogData) -> LogData:
        try:
            with self.engine.begin() as connection:
                connection.execute(
                    text(f"INSERT INTO {self.table} VALUES (:batch_hash, :source)"),
                    {"batch_hash": entity.batch_hash, "source": entity.source},
                )
        except IntegrityError:
            raise ValueError(f"Batch hash {entity.batch_hash} already exists.")

        return LogData(batch_hash=entity.batch_hash, source=entity.source)

    def find(self, entity: LogData) -> LogData:
        result_df = read_sql(
            text(f"SELECT * FROM {self.table} WHERE batch_hash = :batch_hash"),
            con=self.engine,
            params={"batch_hash": entity.batch_hash},
        )

        if result_df.empty:
            raise ValueError(f"Batch hash {entity.batch_hash} not found.")

        return LogData(
            batch_hash=result_df[self.columns[0]].values[0],
            source=result_df[self.columns[1]].values[0],
        )

    def delete(self, entity: LogData) -> bool:
        with self.engine.begin() as connection:
            result = connection.execute(
                text(f"DELETE FROM {self.table} WHERE batch_hash = :batch_hash"),
                {"batch_hash": entity.batch_hash},
            )
            return result.rowcount > 0
