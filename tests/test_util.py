"""Unit tests for dumpty.util module."""

from sqlalchemy import literal_column
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import ProgrammingError

from dumpty.util import CountBig
from dumpty.util import configure_gcs_connector
from dumpty.util import is_transient_db_error
from dumpty.util import normalize_str


class TestNormalizeStr:
    def test_lowercase(self):
        assert normalize_str("Hello") == "hello"

    def test_spaces_replaced(self):
        assert normalize_str("first name") == "first_name"

    def test_special_chars_replaced(self):
        assert normalize_str("col-name.with@chars") == "col_name_with_chars"

    def test_already_normalized(self):
        assert normalize_str("simple_col_123") == "simple_col_123"

    def test_empty_string(self):
        assert normalize_str("") == ""

    def test_all_special(self):
        assert normalize_str("@#$%") == "____"

    def test_mixed_case_with_numbers(self):
        assert normalize_str("Patient_ID_2024") == "patient_id_2024"


class TestCountBig:
    def test_compiles_with_no_args(self):
        stmt = select(CountBig())
        compiled = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "count_big" in compiled.lower()

    def test_compiles_with_expression(self):
        stmt = select(CountBig(literal_column("id")))
        compiled = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "count_big" in compiled.lower()
        assert "id" in compiled


class TestIsTransientDbError:
    MEMORY_TIMEOUT = (
        "('42000', \"[42000] [Microsoft][ODBC Driver 18 for SQL Server][SQL Server]A timeout occurred while "
        "waiting for memory resources to execute the query in resource pool 'default' (2). Rerun the query. "
        '(8645) (SQLExecDirectW)")'
    )

    def test_memory_grant_timeout_is_transient(self):
        exc = ProgrammingError("EXEC sp_spaceused", None, Exception(self.MEMORY_TIMEOUT))
        assert is_transient_db_error(exc)

    def test_pymssql_native_code_is_transient(self):
        exc = OperationalError("SELECT 1", None, Exception(1205, b"Transaction was deadlocked"))
        assert is_transient_db_error(exc)

    def test_invalidated_connection_is_transient(self):
        exc = OperationalError("SELECT 1", None, Exception("connection lost"), connection_invalidated=True)
        assert is_transient_db_error(exc)

    def test_other_db_error_is_not_transient(self):
        exc = ProgrammingError(
            "SELECT * FROM nope", None, Exception("Invalid object name 'nope'. (208) (SQLExecDirectW)")
        )
        assert not is_transient_db_error(exc)

    def test_non_db_error_is_not_transient(self):
        assert not is_transient_db_error(ValueError("(8645) (SQLExecDirectW)"))


class TestConfigureGcsConnector:
    def test_adds_jar_and_registers_filesystem_classes(self):
        props = {"spark.driver.extraClassPath": "/a.jar"}
        configure_gcs_connector(props, "/gcs.jar")

        assert props["spark.driver.extraClassPath"] == "/a.jar:/gcs.jar"
        assert props["spark.hadoop.fs.gs.impl"] == "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"
        assert props["spark.hadoop.fs.AbstractFileSystem.gs.impl"] == "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"

    def test_does_not_duplicate_jar_or_override_explicit_settings(self):
        props = {"spark.driver.extraClassPath": "/gcs.jar", "spark.hadoop.fs.gs.impl": "custom.Impl"}
        configure_gcs_connector(props, "/gcs.jar")

        assert props["spark.driver.extraClassPath"] == "/gcs.jar"
        assert props["spark.hadoop.fs.gs.impl"] == "custom.Impl"
