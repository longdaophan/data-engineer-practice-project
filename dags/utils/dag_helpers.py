"""
Shared Airflow utility functions used across DAGs.
"""
from datetime import datetime
from src.utils.logger import get_logger

logger = get_logger(__name__)


def parse_logical_date(logical_date: str) -> tuple[int, int]:
    """
    Parse an Airflow logical_date string (YYYY-MM-DD) into (year, month).

    Args:
        logical_date: Airflow's {{ ds }} template value.

    Returns:
        Tuple of (year: int, month: int).
    """
    dt = datetime.strptime(logical_date, "%Y-%m-%d")
    return dt.year, dt.month


def log_task_start(task_id: str, logical_date: str, **extra) -> None:
    """Structured log at task start — call at the top of every task callable."""
    logger.info("task_started", task_id=task_id, logical_date=logical_date, **extra)


def log_task_end(task_id: str, logical_date: str, result: dict | None = None) -> None:
    """Structured log at task end."""
    logger.info("task_finished", task_id=task_id, logical_date=logical_date,
                result=result or {})
