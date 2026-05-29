"""
Seeds the data_dictionary table on first run.
Call this from the bootstrap script or the Airflow init task.
"""
from datetime import datetime
from sqlalchemy.orm import Session
from src.metadata.models import DataDictionary, get_engine
from src.utils.logger import get_logger

logger = get_logger(__name__)

# ── Column definitions ────────────────────────────────────────────────────────
DICTIONARY_ENTRIES = [
    # fact_trips
    dict(table_name="fact_trips", column_name="trip_id", data_type="STRING",
         description="Surrogate primary key — SHA-256 hash of VendorID + pickup_datetime + PULocationID.",
         source_column="derived", is_nullable=False, sample_values="a3f2b1..."),
    dict(table_name="fact_trips", column_name="date_key", data_type="INTEGER",
         description="Foreign key to dim_date. Format YYYYMMDD.",
         source_column="tpep_pickup_datetime", is_nullable=False, sample_values="20230115"),
    dict(table_name="fact_trips", column_name="pu_zone_key", data_type="INTEGER",
         description="Foreign key to dim_zone for pickup location.",
         source_column="PULocationID", is_nullable=False, sample_values="161"),
    dict(table_name="fact_trips", column_name="do_zone_key", data_type="INTEGER",
         description="Foreign key to dim_zone for dropoff location.",
         source_column="DOLocationID", is_nullable=True, sample_values="237"),
    dict(table_name="fact_trips", column_name="payment_key", data_type="INTEGER",
         description="Foreign key to dim_payment_type.",
         source_column="payment_type", is_nullable=True, sample_values="1"),
    dict(table_name="fact_trips", column_name="fare_amount", data_type="DOUBLE",
         description="Metered fare calculated by the taximeter. Does not include surcharges or tips.",
         source_column="fare_amount", is_nullable=False, sample_values="12.50"),
    dict(table_name="fact_trips", column_name="tip_amount", data_type="DOUBLE",
         description="Tip amount. Credit card tips are captured automatically; cash tips are not.",
         source_column="tip_amount", is_nullable=False, sample_values="2.50"),
    dict(table_name="fact_trips", column_name="total_amount", data_type="DOUBLE",
         description="Total charged to passenger including fare, surcharges, tips, and tolls.",
         source_column="total_amount", is_nullable=False, sample_values="18.30"),
    dict(table_name="fact_trips", column_name="trip_distance_miles", data_type="DOUBLE",
         description="Trip distance in miles as reported by the taximeter.",
         source_column="trip_distance", is_nullable=False, sample_values="3.2"),
    dict(table_name="fact_trips", column_name="trip_duration_seconds", data_type="INTEGER",
         description="Derived: dropoff_datetime - pickup_datetime in seconds. Range: 60–14400.",
         source_column="derived", is_nullable=False, sample_values="720"),
    dict(table_name="fact_trips", column_name="speed_mph", data_type="DOUBLE",
         description="Derived: trip_distance_miles / (trip_duration_seconds / 3600). Quality indicator.",
         source_column="derived", is_nullable=True, sample_values="16.0"),
    # dim_zone
    dict(table_name="dim_zone", column_name="zone_key", data_type="INTEGER",
         description="Primary key. Matches LocationID in TLC raw data (1–265).",
         source_column="LocationID", is_nullable=False, sample_values="161"),
    dict(table_name="dim_zone", column_name="zone_name", data_type="STRING",
         description="Human-readable zone name, e.g. 'JFK Airport'.",
         source_column="Zone", is_nullable=True, sample_values="JFK Airport"),
    dict(table_name="dim_zone", column_name="borough", data_type="STRING",
         description="NYC borough: Manhattan, Brooklyn, Queens, Bronx, Staten Island, EWR.",
         source_column="Borough", is_nullable=True, sample_values="Queens"),
    # dim_date
    dict(table_name="dim_date", column_name="date_key", data_type="INTEGER",
         description="Primary key in YYYYMMDD format.",
         source_column="derived", is_nullable=False, sample_values="20230115"),
    dict(table_name="dim_date", column_name="is_weekend", data_type="BOOLEAN",
         description="True if Saturday or Sunday.",
         source_column="derived", is_nullable=False, sample_values="False"),
    # dim_payment_type
    dict(table_name="dim_payment_type", column_name="payment_key", data_type="INTEGER",
         description="1=Credit card, 2=Cash, 3=No charge, 4=Dispute, 5=Unknown, 6=Voided trip.",
         source_column="payment_type", is_nullable=False, sample_values="1"),
    # mart
    dict(table_name="mart_daily_zone_summary", column_name="total_trips", data_type="BIGINT",
         description="Count of completed trips for this date + borough combination.",
         source_column="derived", is_nullable=False, sample_values="45231"),
    dict(table_name="mart_daily_zone_summary", column_name="avg_tip_pct", data_type="DOUBLE",
         description="Average tip as a fraction of fare_amount. Only meaningful for credit card payments.",
         source_column="derived", is_nullable=True, sample_values="0.18"),
]


def seed_data_dictionary() -> int:
    """Insert all dictionary entries. Skips existing rows (idempotent). Returns inserted count."""
    engine = get_engine()
    inserted = 0
    with Session(engine) as session:
        for entry in DICTIONARY_ENTRIES:
            exists = session.query(DataDictionary).filter_by(
                table_name=entry["table_name"],
                column_name=entry["column_name"],
            ).first()
            if not exists:
                session.add(DataDictionary(**entry, last_updated=datetime.utcnow()))
                inserted += 1
        session.commit()
    logger.info("data_dictionary_seeded", inserted=inserted, total=len(DICTIONARY_ENTRIES))
    return inserted
