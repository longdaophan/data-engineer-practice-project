"""
SQLAlchemy ORM models for the metadata / observability database.
All pipeline jobs write here so Streamlit can surface health metrics.
"""
from datetime import datetime
from sqlalchemy import (
    Boolean, Column, DateTime, Float, Integer, JSON, String, Text,
    ForeignKey, create_engine,
)
from sqlalchemy.orm import DeclarativeBase, relationship
from src.utils.config import get_settings


class Base(DeclarativeBase):
    pass


class PipelineRun(Base):
    __tablename__ = "pipeline_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    dag_id = Column(String(100), nullable=False)
    partition = Column(String(20), nullable=False)          # YYYY-MM
    status = Column(String(20), nullable=False)              # RUNNING | SUCCESS | FAILED | SKIPPED
    started_at = Column(DateTime, default=datetime.utcnow)
    finished_at = Column(DateTime, nullable=True)
    duration_s = Column(Float, nullable=True)
    records_ingested = Column(Integer, nullable=True)
    records_silver = Column(Integer, nullable=True)
    records_gold = Column(Integer, nullable=True)
    error_message = Column(Text, nullable=True)

    metrics = relationship("JobMetric", back_populates="run", cascade="all, delete-orphan")
    dq_results = relationship("DQResult", back_populates="run", cascade="all, delete-orphan")
    quarantine_logs = relationship("QuarantineLog", back_populates="run", cascade="all, delete-orphan")


class JobMetric(Base):
    __tablename__ = "job_metrics"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(Integer, ForeignKey("pipeline_runs.id"), nullable=False)
    job_name = Column(String(100), nullable=False)
    started_at = Column(DateTime, nullable=True)
    finished_at = Column(DateTime, nullable=True)
    duration_s = Column(Float, nullable=True)
    records_in = Column(Integer, nullable=True)
    records_out = Column(Integer, nullable=True)
    records_rejected = Column(Integer, nullable=True)
    data_freshness_hours = Column(Float, nullable=True)
    notes = Column(JSON, nullable=True)                      # Flexible extra metrics

    run = relationship("PipelineRun", back_populates="metrics")


class DQResult(Base):
    __tablename__ = "dq_results"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(Integer, ForeignKey("pipeline_runs.id"), nullable=False)
    layer = Column(String(20), nullable=False)               # bronze | silver | gold
    suite_name = Column(String(100), nullable=False)
    checks_total = Column(Integer, nullable=False)
    checks_passed = Column(Integer, nullable=False)
    checks_failed = Column(Integer, nullable=False)
    dq_score = Column(Float, nullable=False)                 # passed/total * 100
    failed_checks = Column(JSON, nullable=True)
    quarantine_count = Column(Integer, default=0)
    checked_at = Column(DateTime, default=datetime.utcnow)

    run = relationship("PipelineRun", back_populates="dq_results")


class QuarantineLog(Base):
    __tablename__ = "quarantine_log"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(Integer, ForeignKey("pipeline_runs.id"), nullable=True)
    layer = Column(String(20), nullable=False)
    source_partition = Column(String(20), nullable=True)
    quarantine_path = Column(Text, nullable=False)
    record_count = Column(Integer, nullable=False)
    violations = Column(JSON, nullable=True)
    quarantined_at = Column(DateTime, default=datetime.utcnow)

    run = relationship("PipelineRun", back_populates="quarantine_logs")


class DataDictionary(Base):
    __tablename__ = "data_dictionary"

    id = Column(Integer, primary_key=True, autoincrement=True)
    table_name = Column(String(100), nullable=False)
    column_name = Column(String(100), nullable=False)
    data_type = Column(String(50), nullable=True)
    description = Column(Text, nullable=True)
    source_column = Column(String(100), nullable=True)
    is_nullable = Column(Boolean, default=True)
    sample_values = Column(Text, nullable=True)
    business_owner = Column(String(50), nullable=True)
    last_updated = Column(DateTime, default=datetime.utcnow)


def get_engine():
    settings = get_settings()
    return create_engine(settings.postgres_dsn, pool_pre_ping=True)


def init_db() -> None:
    """Create all tables if they don't exist. Safe to call repeatedly."""
    engine = get_engine()
    Base.metadata.create_all(engine)
