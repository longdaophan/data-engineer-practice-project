"""Unit tests for quarantine logic (metadata writing)."""
import pytest
from unittest.mock import patch, MagicMock
from src.ingestion.quarantine import quarantine_file


def test_quarantine_file_uploads_and_logs(tmp_path):
    """quarantine_file should call upload_file and write a QuarantineLog row."""
    test_file = tmp_path / "yellow_tripdata_2023-01.parquet"
    test_file.write_bytes(b"fake parquet content")
    violations = ["MISSING_COLUMN: fare_amount", "DTYPE_MISMATCH: PULocationID"]

    with patch("src.ingestion.quarantine.upload_file", return_value=True) as mock_upload, \
         patch("src.ingestion.quarantine.get_engine") as mock_engine:

        mock_session = MagicMock()
        mock_engine.return_value.connect.return_value.__enter__ = lambda s: mock_session
        mock_engine.return_value.connect.return_value.__exit__ = MagicMock(return_value=False)

        # Use context manager mock for Session
        with patch("src.ingestion.quarantine.Session") as mock_session_cls:
            mock_sess_instance = MagicMock()
            mock_session_cls.return_value.__enter__ = lambda s: mock_sess_instance
            mock_session_cls.return_value.__exit__ = MagicMock(return_value=False)

            key = quarantine_file(str(test_file), partition="2023-01",
                                  violations=violations, run_id=None)

    assert "2023-01" in key
    mock_upload.assert_called_once()
    assert mock_sess_instance.commit.assert_called_once()


def test_quarantine_key_format():
    """Quarantine key should follow schema_rejects/YYYY-MM/filename pattern."""
    with patch("src.ingestion.quarantine.upload_file"), \
         patch("src.ingestion.quarantine.Session"):
        import tempfile, os
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            f.write(b"fake")
            path = f.name
        try:
            with patch("src.ingestion.quarantine.get_engine"):
                key = quarantine_file(path, partition="2024-06", violations=["TEST"], run_id=None)
            assert key.startswith("schema_rejects/2024-06/")
        finally:
            os.unlink(path)
