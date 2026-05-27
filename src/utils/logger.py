"""
Structured JSON logger.
Usage:
    from src.utils.logger import get_logger
    logger = get_logger(__name__)
    logger.info("file_downloaded", partition="2023-01", size_bytes=45_000_000)
"""
import logging
import sys
from pythonjsonlogger import jsonlogger
from src.utils.config import get_settings


def _setup_root_logger() -> None:
    """Configure root logger once for the entire container process."""
    root = logging.getLogger()

    # Guard: chỉ setup một lần duy nhất
    if root.handlers:
        return

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        jsonlogger.JsonFormatter(
            fmt="%(asctime)s %(levelname)s %(name)s %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )
    )
    root.addHandler(handler)

    settings = get_settings()
    root.setLevel(getattr(logging, settings.log_level.upper(), logging.INFO))


def get_logger(name: str) -> logging.Logger:
    """Return a named logger that propagates to the single root handler."""
    _setup_root_logger()
    return logging.getLogger(name)  # propagate=True by default, không cần handler riêng