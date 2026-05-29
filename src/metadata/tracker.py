"""
Context manager for tracking pipeline job metrics.

Usage:
    with JobTracker(run_id=run.id, job_name="bronze_to_silver", partition="2023-01") as tracker:
        df = spark.read...
        tracker.set_records_in(df.count())
        result_df = transform(df)
        tracker.set_records_out(result_df.count())
    # On __exit__: duration is computed, row written to job_metrics
"""
import time
from datetime import datetime
from typing import Optional
from sqlalchemy.orm import Session
from src.metadata.models import JobMetric, PipelineRun, get_engine
from src.utils.logger import get_logger

logger = get_logger(__name__)


class JobTracker:
    def __init__(self, run_id: int, job_name: str, partition: str):
        self.run_id = run_id
        self.job_name = job_name
        self.partition = partition
        self._started_at: Optional[datetime] = None
        self._records_in: Optional[int] = None
        self._records_out: Optional[int] = None
        self._records_rejected: Optional[int] = None
        self._data_freshness_hours: Optional[float] = None
        self._notes: dict = {}
        self._engine = get_engine()

    def __enter__(self) -> "JobTracker":
        self._started_at = datetime.utcnow()
        self._start_time = time.perf_counter()
        logger.info(
            "job_started",
            job_name=self.job_name,
            partition=self.partition,
            run_id=self.run_id,
        )
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        duration_s = time.perf_counter() - self._start_time
        finished_at = datetime.utcnow()
        status = "FAILED" if exc_type else "SUCCESS"

        metric = JobMetric(
            run_id=self.run_id,
            job_name=self.job_name,
            started_at=self._started_at,
            finished_at=finished_at,
            duration_s=round(duration_s, 3),
            records_in=self._records_in,
            records_out=self._records_out,
            records_rejected=self._records_rejected,
            data_freshness_hours=self._data_freshness_hours,
            notes=self._notes or None,
        )
        with Session(self._engine) as session:
            session.add(metric)
            session.commit()

        logger.info(
            "job_finished",
            job_name=self.job_name,
            partition=self.partition,
            run_id=self.run_id,
            status=status,
            duration_s=round(duration_s, 3),
            records_in=self._records_in,
            records_out=self._records_out,
            records_rejected=self._records_rejected,
        )
        return False  # Don't suppress exceptions

    # ── Setters called from inside the `with` block ──────────────────────────
    def set_records_in(self, count: int) -> None:
        self._records_in = count

    def set_records_out(self, count: int) -> None:
        self._records_out = count

    def set_records_rejected(self, count: int) -> None:
        self._records_rejected = count

    def set_freshness(self, hours: float) -> None:
        self._data_freshness_hours = hours

    def add_note(self, key: str, value) -> None:
        self._notes[key] = value


def create_pipeline_run(dag_id: str, partition: str) -> PipelineRun:
    """Insert a new PipelineRun row with RUNNING status. Returns the ORM object."""
    engine = get_engine()
    run = PipelineRun(dag_id=dag_id, partition=partition, status="RUNNING")
    with Session(engine) as session:
        session.add(run)
        session.commit()
        session.refresh(run)
        logger.info("pipeline_run_created", run_id=run.id, dag_id=dag_id, partition=partition)
        return run


def finish_pipeline_run(run_id: int, status: str, error_message: Optional[str] = None) -> None:
    """Mark a PipelineRun as finished (SUCCESS or FAILED)."""
    engine = get_engine()
    with Session(engine) as session:
        run = session.get(PipelineRun, run_id)
        if run:
            run.status = status
            run.finished_at = datetime.utcnow()
            if run.started_at:
                run.duration_s = (run.finished_at - run.started_at).total_seconds()
            run.error_message = error_message
            session.commit()
