"""
SparkSession factory.
All Spark jobs import get_spark() from here — never create sessions inline.

Delta Lake + MinIO (S3A) are configured here once.
"""
from pyspark.sql import SparkSession
from src.utils.config import get_settings
from src.utils.logger import get_logger

logger = get_logger(__name__)

# Pin versions to match the Docker image
DELTA_VERSION = "3.2.0"
SCALA_VERSION = "2.12"
HADOOP_AWS_VERSION = "3.3.4"
AWS_SDK_VERSION = "1.12.262"


def get_spark(app_name: str = "nexlab-pipeline") -> SparkSession:
    """
    Return (or create) a SparkSession with Delta Lake and MinIO configured.

    Args:
        app_name: Shown in the Spark UI.
    """
    settings = get_settings()

    spark = (
        SparkSession.builder.appName(app_name)
        # ── Delta Lake ────────────────────────────────────────────────────────
        .config(
            "spark.jars.packages",
            f"io.delta:delta-spark_{SCALA_VERSION}:{DELTA_VERSION},"
            f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION},"
            f"com.amazonaws:aws-java-sdk-bundle:{AWS_SDK_VERSION}",
        )
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # ── MinIO / S3A ───────────────────────────────────────────────────────
        .config("spark.hadoop.fs.s3a.endpoint", settings.aws_endpoint_url)
        .config("spark.hadoop.fs.s3a.access.key", settings.aws_access_key_id)
        .config("spark.hadoop.fs.s3a.secret.key", settings.aws_secret_access_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # ── Performance tuning (local mode) ───────────────────────────────────
        .config("spark.sql.shuffle.partitions", str(settings.spark_shuffle_partitions))
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        # ── Misc ──────────────────────────────────────────────────────────────
        .config("spark.sql.session.timeZone", "UTC")
        .master(settings.spark_master_url)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("INFO")
    logger.info("spark_session_created", app_name=app_name, master=settings.spark_master_url)
    return spark
