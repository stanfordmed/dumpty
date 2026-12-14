"""Integration tests for dumpty.pipeline — requires a running MSSQL container.

Run with:  pytest -m integration
"""

from queue import Queue
from threading import Event
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from sqlalchemy import MetaData
from sqlalchemy import Table
from sqlalchemy.exc import ProgrammingError
from tenacity import Retrying
from tenacity import stop_after_attempt

from dumpty import pipeline as pipeline_module
from dumpty.config import Config
from dumpty.config import JdbcConfig
from dumpty.config import SparkConfig
from dumpty.config import SqlalchemyConfig
from dumpty.extract import Extract
from dumpty.pipeline import Pipeline
from dumpty.pipeline import QueueWorkerPool
from dumpty.pipeline import Step


TEST_SCHEMA = "dumpty_test"


def _make_config(mssql_engine) -> Config:
    """Build a Config pointing at the test MSSQL container."""
    url = str(mssql_engine.url)
    return Config(
        spark=SparkConfig(threads=2, properties={}),
        jdbc=JdbcConfig(url=url.replace("+pyodbc", ""), properties={}),
        sqlalchemy=SqlalchemyConfig(url=url, isolation_level="READ UNCOMMITTED"),
        schema=TEST_SCHEMA,
        tables=["patients", "encounters", "empty_table", "no_pk_table"],
        schemaonly=False,  # need full introspection for row counts
    )


@pytest.fixture()
def pipeline_config(mssql_setup):
    return _make_config(mssql_setup)


@pytest.fixture()
def retryer():
    return Retrying(stop=stop_after_attempt(1))


# ---------------------------------------------------------------------------
# BQ Schema generation (static, no container needed but tested with real table)
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestBqSchema:
    def test_schema_from_patients(self, mssql_setup, pipeline_config):
        metadata = MetaData(schema=TEST_SCHEMA)
        table = Table("patients", metadata, autoload_with=mssql_setup)
        schema = Pipeline.bq_schema(table)

        names = {s["name"] for s in schema}
        assert "patient_id" in names
        assert "first_name" in names
        assert "score" in names

        # Verify type mappings
        by_name = {s["name"]: s for s in schema}
        assert by_name["patient_id"]["type"] == "INT64"
        assert by_name["first_name"]["type"] == "STRING"
        assert by_name["dob"]["type"] == "DATE"
        assert by_name["score"]["type"] in ("NUMERIC", "INT64", "FLOAT64")

    def test_schema_normalizes_names(self, mssql_setup, pipeline_config):
        metadata = MetaData(schema=TEST_SCHEMA)
        table = Table("patients", metadata, autoload_with=mssql_setup)
        schema = Pipeline.bq_schema(table)
        for s in schema:
            assert s["name"] == s["name"].lower()
            assert " " not in s["name"]


# ---------------------------------------------------------------------------
# Introspection (requires MSSQL container)
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestIntrospect:
    @patch("dumpty.pipeline.GCP")
    def test_introspect_patients(self, mock_gcp_cls, mssql_setup, pipeline_config, retryer):
        pipeline = Pipeline(mssql_setup, retryer, pipeline_config)
        extract = Extract("patients")
        result = pipeline.introspect(extract)

        assert result.rows == 100
        assert result.bq_schema is not None
        assert len(result.bq_schema) > 0
        assert result.introspect_date is not None

    @patch("dumpty.pipeline.GCP")
    def test_introspect_empty_table(self, mock_gcp_cls, mssql_setup, pipeline_config, retryer):
        pipeline = Pipeline(mssql_setup, retryer, pipeline_config)
        extract = Extract("empty_table")
        result = pipeline.introspect(extract)

        assert result.rows == 0

    @patch("dumpty.pipeline.GCP")
    def test_introspect_no_pk_table(self, mock_gcp_cls, mssql_setup, pipeline_config, retryer):
        pipeline = Pipeline(mssql_setup, retryer, pipeline_config)
        extract = Extract("no_pk_table")
        result = pipeline.introspect(extract)

        assert result.rows == 10
        assert result.partition_column is None

    @patch("dumpty.pipeline.GCP")
    def test_introspect_encounters_string_pk(self, mock_gcp_cls, mssql_setup, pipeline_config, retryer):
        pipeline = Pipeline(mssql_setup, retryer, pipeline_config)
        extract = Extract("encounters")
        result = pipeline.introspect(extract)

        assert result.rows == 50
        assert result.bq_schema is not None


# ---------------------------------------------------------------------------
# Reconcile (requires MSSQL container)
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestReconcile:
    @patch("dumpty.pipeline.GCP")
    def test_reconcile_valid_tables(self, mock_gcp_cls, mssql_setup, pipeline_config, retryer):
        pipeline = Pipeline(mssql_setup, retryer, pipeline_config)
        pipeline.reconcile(["patients", "encounters"])  # should not raise

    @patch("dumpty.pipeline.GCP")
    def test_reconcile_invalid_table_raises(self, mock_gcp_cls, mssql_setup, pipeline_config, retryer):
        from dumpty.exceptions import ValidationError

        pipeline = Pipeline(mssql_setup, retryer, pipeline_config)
        with pytest.raises(ValidationError, match="nonexistent_table"):
            pipeline.reconcile(["patients", "nonexistent_table"])


# ---------------------------------------------------------------------------
# DataFrame helpers (no container needed)
# ---------------------------------------------------------------------------


class TestDataFrameHelpers:
    def test_normalize_df(self):
        """Test normalize_df calls select with normalized column names."""
        mock_df = MagicMock()
        mock_df.columns = ["col_a", "col_b"]
        # col() requires SparkContext, so patch it
        with patch("dumpty.pipeline.col") as mock_col:
            mock_col.side_effect = lambda x: MagicMock(alias=MagicMock(return_value=x))
            Pipeline.normalize_df(mock_df)
            mock_df.select.assert_called_once()

    def test_empty_cols_no_match(self):
        mock_df = MagicMock()
        mock_df.columns = ["id", "name"]
        result = Pipeline.empty_cols(mock_df, "other_table", "some_table.name")
        # No columns dropped because table name doesn't match
        assert result == mock_df

    def test_empty_cols_with_match(self):
        mock_df = MagicMock()
        mock_df.columns = ["id", "name", "ssn"]
        Pipeline.empty_cols(mock_df, "patients", "patients.ssn")
        mock_df.select.assert_called_once()


# ---------------------------------------------------------------------------
# UDT registration (requires MSSQL container with UDTs created in conftest)
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestUdtRegistration:
    @patch("dumpty.pipeline.GCP")
    def test_udts_registered_in_ischema(self, mock_gcp_cls, mssql_setup, pipeline_config, retryer):
        Pipeline(mssql_setup, retryer, pipeline_config)
        ischema = mssql_setup.dialect.ischema_names
        assert "VDT_SERIALNUMBER" in ischema
        assert "VDT_DATETIME" in ischema
        assert "VDT_FLAG" in ischema
        assert "VDT_NAME" in ischema

    @patch("dumpty.pipeline.GCP")
    def test_udt_table_reflects_correct_types(self, mock_gcp_cls, mssql_setup, pipeline_config, retryer):
        Pipeline(mssql_setup, retryer, pipeline_config)
        metadata = MetaData(schema=TEST_SCHEMA)
        table = Table("udt_table", metadata, autoload_with=mssql_setup)
        schema = Pipeline.bq_schema(table)

        by_name = {s["name"]: s for s in schema}
        assert by_name["ser"]["type"] == "INT64"
        assert by_name["event_time"]["type"] == "DATETIME"
        assert by_name["active"]["type"] == "STRING"
        assert by_name["label"]["type"] == "STRING"

    @patch("dumpty.pipeline.GCP")
    def test_udt_introspect_succeeds(self, mock_gcp_cls, mssql_setup, pipeline_config, retryer):
        pipeline = Pipeline(mssql_setup, retryer, pipeline_config)
        extract = Extract("udt_table")
        result = pipeline.introspect(extract)
        assert result.rows == 1
        assert result.bq_schema is not None
        assert len(result.bq_schema) == 4


# ---------------------------------------------------------------------------
# Retry and shutdown behavior (no container needed)
# ---------------------------------------------------------------------------


def _bare_pipeline(retryer: Retrying) -> Pipeline:
    pipeline = Pipeline.__new__(Pipeline)
    pipeline.retryer = retryer
    pipeline._shut_down = False
    pipeline._spark_session = MagicMock()
    return pipeline


def _idle_pool(size: int = 1) -> QueueWorkerPool:
    return QueueWorkerPool(Step(MagicMock(), Queue(), Queue(), Queue()), size)


class TestSparkMaster:
    def test_defaults_to_spark_cluster_retry_count(self):
        assert Pipeline.spark_master(8, {}) == "local[8,4]"

    @pytest.mark.parametrize("value", [20, "20"])
    def test_honors_task_max_failures(self, value):
        assert Pipeline.spark_master(8, {"spark.task.maxFailures": value}) == "local[8,20]"


class TestIntrospectRetry:
    MEMORY_TIMEOUT = ProgrammingError("EXEC sp_spaceused", None, Exception("... (8645) (SQLExecDirectW)"))

    def test_retries_transient_error(self):
        pipeline = _bare_pipeline(Retrying(stop=stop_after_attempt(3), reraise=True))
        extract = Extract("t")
        pipeline.introspect = MagicMock(side_effect=[self.MEMORY_TIMEOUT, self.MEMORY_TIMEOUT, extract])  # type: ignore[method-assign]

        assert pipeline._introspect_with_retry(extract) is extract
        assert pipeline.introspect.call_count == 3

    def test_does_not_retry_other_errors(self):
        pipeline = _bare_pipeline(Retrying(stop=stop_after_attempt(3), reraise=True))
        pipeline.introspect = MagicMock(side_effect=ValueError("boom"))  # type: ignore[method-assign]

        with pytest.raises(ValueError):
            pipeline._introspect_with_retry(Extract("t"))
        assert pipeline.introspect.call_count == 1


class TestShutdown:
    def _pipeline(self) -> Pipeline:
        pipeline = _bare_pipeline(Retrying(stop=stop_after_attempt(1)))
        pipeline.introspect_workers = _idle_pool()
        pipeline.extract_workers = _idle_pool()
        pipeline.load_workers = _idle_pool()
        return pipeline

    def test_stops_workers_before_spark(self):
        pipeline = self._pipeline()
        alive_at_stop = []
        pipeline._spark_session.stop.side_effect = lambda: alive_at_stop.append(
            pipeline.introspect_workers.alive_count()
            + pipeline.extract_workers.alive_count()
            + pipeline.load_workers.alive_count()
        )

        pipeline.shutdown()

        assert alive_at_stop == [0]
        pipeline._spark_session.sparkContext.cancelAllJobs.assert_not_called()

    def test_retryable_after_failed_cleanup(self):
        pipeline = self._pipeline()
        pipeline._spark_session.stop.side_effect = [KeyboardInterrupt, None]

        with pytest.raises(KeyboardInterrupt):
            pipeline.shutdown()
        pipeline.shutdown()

        assert pipeline._spark_session.stop.call_count == 2

    def test_retryable_after_interrupt_during_worker_shutdown(self):
        pipeline = self._pipeline()
        real_shutdown = pipeline.extract_workers.shutdown
        calls = []

        def interrupt_once():
            calls.append(1)
            if len(calls) == 1:
                raise KeyboardInterrupt
            real_shutdown()

        pipeline.extract_workers.shutdown = interrupt_once  # type: ignore[method-assign]

        with pytest.raises(KeyboardInterrupt):
            pipeline.shutdown()
        pipeline.shutdown()

        pipeline._spark_session.stop.assert_called_once()

    def test_idempotent(self):
        pipeline = self._pipeline()
        pipeline.shutdown()
        pipeline.shutdown()
        pipeline._spark_session.stop.assert_called_once()

    def test_cancels_spark_jobs_when_workers_stay_busy(self, monkeypatch):
        monkeypatch.setattr(pipeline_module, "SHUTDOWN_GRACE_S", 0.2)
        monkeypatch.setattr(pipeline_module, "SHUTDOWN_CANCEL_WAIT_S", 0.2)
        pipeline = self._pipeline()
        release = Event()
        step = Step(lambda extract: release.wait(5) and extract, Queue(), Queue(), Queue())
        pipeline.extract_workers = QueueWorkerPool(step, 1)
        step.in_queue.put(Extract("t"))
        while not pipeline.extract_workers.busy_count():
            pass

        try:
            pipeline.shutdown()
            pipeline._spark_session.sparkContext.cancelAllJobs.assert_called_once()
            pipeline._spark_session.stop.assert_called_once()
        finally:
            release.set()

    def test_worker_blocked_on_full_queue_exits(self):
        out_queue: Queue = Queue(1)
        out_queue.put(Extract("full"))
        step = Step(lambda extract: extract, Queue(), out_queue, Queue())
        pool = QueueWorkerPool(step, 1)
        step.in_queue.put(Extract("t"))
        while not pool.busy_count():
            pass

        pool.shutdown()
        pool.workers[0].join(5)

        assert not pool.workers[0].is_alive()
