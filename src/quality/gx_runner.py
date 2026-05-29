"""
Great Expectations runner — integrates with Spark DataFrames.

Usage:
    result = run_suite(spark_df, suite_path="src/quality/expectations/silver_trips_suite.json",
                       layer="silver", partition="2023-01", run_id=42)
    if not result.passed:
        raise RuntimeError(f"DQ failed: {result.failed_checks}")
"""
import json
from dataclasses import dataclass, field
from datetime import datetime
from pyspark.sql import functions as F
from sqlalchemy.orm import Session
from src.metadata.models import DQResult, get_engine
from src.utils.logger import get_logger

logger = get_logger(__name__)


@dataclass
class DQRunResult:
    passed: bool
    dq_score: float
    checks_total: int
    checks_passed: int
    checks_failed: int
    failed_checks: list[str] = field(default_factory=list)
    quarantine_count: int = 0


def _load_suite(suite_path: str) -> list[dict]:
    """Load expectation definitions from JSON file."""
    with open(suite_path, "r") as f:
        suite = json.load(f)
    return suite.get("expectations", [])


def _evaluate_expectation(df, expectation: dict) -> tuple[bool, str]:
    """
    Evaluate a single expectation against a Spark DataFrame.
    Returns (passed: bool, expectation_name: str).

    Extend this function to add more expectation types.
    """
    

    exp_type = expectation["type"]
    col = expectation.get("column")
    kwargs = expectation.get("kwargs", {})

    try:
        if exp_type == "not_null":
            failed = df.filter(F.col(col).isNull()).count()
            return failed == 0, f"not_null({col})"

        elif exp_type == "unique":
            total = df.count()
            distinct = df.select(col).distinct().count()
            return total == distinct, f"unique({col})"

        elif exp_type == "between":
            min_v, max_v = kwargs["min_value"], kwargs["max_value"]
            failed = df.filter(
                (F.col(col) < min_v) | (F.col(col) > max_v)
            ).count()
            return failed == 0, f"between({col},{min_v},{max_v})"

        elif exp_type == "in_set":
            allowed = set(kwargs["value_set"])
            failed = df.filter(~F.col(col).isin(list(allowed))).count()
            return failed == 0, f"in_set({col})"

        elif exp_type == "row_count_gte":
            return df.count() >= kwargs["min_count"], f"row_count_gte({kwargs['min_count']})"

        elif exp_type == "temporal_order":
            # dropoff >= pickup
            col_start, col_end = kwargs["start_col"], kwargs["end_col"]
            failed = df.filter(F.col(col_end) < F.col(col_start)).count()
            return failed == 0, f"temporal_order({col_start}<={col_end})"

        elif exp_type == "referential_integrity":
            # Check FK exists in a reference set passed in kwargs
            ref_values = set(kwargs["reference_values"])
            failed = df.filter(~F.col(col).isin(list(ref_values))).count()
            return failed == 0, f"referential_integrity({col})"

        else:
            logger.warning("unknown_expectation_type", exp_type=exp_type)
            return True, f"unknown({exp_type})"

    except Exception as e:
        logger.error("expectation_evaluation_error", exp_type=exp_type, column=col, error=str(e))
        return False, f"error({exp_type},{col})"


def run_suite(
    spark_df,
    suite_path: str,
    layer: str,
    partition: str,
    run_id: int,
    critical_only_blocks: bool = True,
) -> DQRunResult:
    """
    Run all expectations in a suite against a Spark DataFrame.

    Args:
        spark_df: The DataFrame to validate.
        suite_path: Path to the JSON expectation suite.
        layer: 'bronze' | 'silver' | 'gold'
        partition: YYYY-MM
        run_id: PipelineRun.id
        critical_only_blocks: If True, only critical=True expectations trigger a pipeline failure.

    Returns:
        DQRunResult with pass/fail details.
    """
    expectations = _load_suite(suite_path)
    passed_names = []
    failed_names = []
    critical_failures = []

    for exp in expectations:
        ok, name = _evaluate_expectation(spark_df, exp)
        if ok:
            passed_names.append(name)
        else:
            failed_names.append(name)
            if exp.get("critical", True):
                critical_failures.append(name)

    total = len(expectations)
    n_passed = len(passed_names)
    n_failed = len(failed_names)
    score = round(n_passed / total * 100, 2) if total > 0 else 100.0

    suite_passed = len(critical_failures) == 0

    # Write result to metadata_db
    engine = get_engine()
    with Session(engine) as session:
        result_row = DQResult(
            run_id=run_id,
            layer=layer,
            suite_name=suite_path.split("/")[-1].replace(".json", ""),
            checks_total=total,
            checks_passed=n_passed,
            checks_failed=n_failed,
            dq_score=score,
            failed_checks=failed_names if failed_names else None,
            checked_at=datetime.utcnow(),
        )
        session.add(result_row)
        session.commit()

    log_level = "info" if suite_passed else "warning"
    getattr(logger, log_level)(
        "dq_suite_result",
        layer=layer,
        partition=partition,
        dq_score=score,
        passed=n_passed,
        failed=n_failed,
        failed_checks=failed_names,
    )

    return DQRunResult(
        passed=suite_passed,
        dq_score=score,
        checks_total=total,
        checks_passed=n_passed,
        checks_failed=n_failed,
        failed_checks=failed_names,
    )
