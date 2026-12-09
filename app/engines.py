"""Lazy engine integrations. Never substitute fixture answers for an unavailable engine."""
import importlib
from dataclasses import dataclass


@dataclass
class Reply:
    result: dict
    receipt: dict | None = None


class RelationalEngine:
    def __init__(self, snapshot_id, timeout_ms):
        self.snapshot_id, self.timeout_ms = snapshot_id, timeout_ms
        self.connection = None

    def execute(self, query_id, params, snapshot_id, limit):
        from relational.load import read_receipt
        from relational.query import RelationalAdapter
        from relational.runtime import connect
        import psycopg2
        try:
            connection = connect()
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            raise ConnectionError('Database unavailable') from None
        self.connection = connection
        try:
            result = RelationalAdapter(connection, self.snapshot_id, timeout_ms=self.timeout_ms).execute(
                query_id, params, snapshot_id, limit)
            receipt = None
            if result['status'] == 'ok':
                with connection, connection.cursor() as cursor:
                    receipt = read_receipt(cursor, snapshot_id)
            return Reply(result, receipt)
        finally:
            self.connection = None
            connection.close()

    def cancel(self):
        connection = self.connection
        if connection is not None:
            connection.cancel()

    def close(self):
        pass


class SparkEngine:
    def __init__(self, snapshot_id, warehouse, master, layout):
        self.snapshot_id, self.warehouse, self.master, self.layout = snapshot_id, warehouse, master, layout
        self.runtime = self.session = self.adapter = None

    def execute(self, *args):
        if self.adapter is None:
            from spark.query import SparkAdapter
            from spark.runtime import open_session
            self.runtime = open_session(self.master, 'movie-query-app')
            self.session = self.runtime.__enter__()
            self.adapter = SparkAdapter(self.session, self.warehouse, self.snapshot_id, layout=self.layout)
        result = self.adapter.execute(*args)
        return Reply(result, self.adapter.receipt)

    def cancel(self):
        if self.session is not None:
            self.session.sparkContext.cancelAllJobs()

    def close(self):
        if self.runtime is not None:
            self.runtime.__exit__(None, None, None)
            self.runtime = self.session = self.adapter = None


class ExternalEngine:
    """Trusted local factory returns an adapter with execute(), receipt, cancel(), close()."""
    def __init__(self, reference, snapshot_id, timeout_ms):
        self.reference, self.snapshot_id, self.timeout_ms = reference, snapshot_id, timeout_ms
        self.adapter = None

    def execute(self, *args):
        if self.adapter is None:
            module, factory = self.reference.split(':', 1)
            self.adapter = getattr(importlib.import_module(module), factory)(
                snapshot_id=self.snapshot_id, timeout_ms=self.timeout_ms)
        return Reply(self.adapter.execute(*args), self.adapter.receipt)

    def cancel(self):
        if self.adapter is not None:
            self.adapter.cancel()

    def close(self):
        if self.adapter is not None:
            self.adapter.close()
