"""
Structured JSON logger.
Usage:
    from src.utils.logger import get_logger

    logger = get_logger(__name__)

    logger.info(
        "file_downloaded",
        partition="2023-01",
        size_bytes=45_000_000,
    )
"""

import logging
import sys

from pythonjsonlogger import jsonlogger

from src.utils.config import get_settings


class StructuredAdapter(logging.LoggerAdapter):
    """
    Allow structured keyword logging like:

        logger.info("event", key=value)

    by automatically moving unknown kwargs into `extra`.
    """

    RESERVED_KWARGS = {
        "exc_info",
        "stack_info",
        "stacklevel",
        "extra",
    }

    def process(self, msg, kwargs):
        extra = kwargs.pop("extra", {})

        # Move all non-reserved kwargs into `extra`
        dynamic_extra = {
            key: value
            for key, value in list(kwargs.items())
            if key not in self.RESERVED_KWARGS
        }

        # Remove moved kwargs
        for key in dynamic_extra:
            kwargs.pop(key)

        extra.update(dynamic_extra)
        kwargs["extra"] = extra

        return msg, kwargs


def _setup_root_logger() -> None:
    """Configure root logger once for the entire process."""
    root = logging.getLogger()

    # Prevent duplicate handlers
    if root.handlers:
        return

    handler = logging.StreamHandler(sys.stdout)

    formatter = jsonlogger.JsonFormatter(
        fmt="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    handler.setFormatter(formatter)

    root.addHandler(handler)

    settings = get_settings()

    root.setLevel(
        getattr(logging, settings.log_level.upper(), logging.INFO)
    )


def get_logger(name: str) -> StructuredAdapter:
    """
    Return structured logger supporting:

        logger.info("event", key=value)
    """
    _setup_root_logger()

    base_logger = logging.getLogger(name)

    return StructuredAdapter(base_logger, {})