"""
Unit tests for build_dimensional_model/build_dimensional_model.py

Tests for static mappings, date/time dimension logic, and fact table transformations.
"""

import os
import sys
from datetime import date, timedelta

import pytest
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from build_dimensional_model.build_dimensional_model import (
    VENDORS,
    RATE_CODES,
    PAYMENT_TYPES,
    RAW_CATALOG,
    RAW_DATABASE,
    DIMENSIONAL_CATALOG,
    DIMENSIONAL_DATABASE,
)


class TestVendorsMapping:
    """Tests for VENDORS static mapping."""
    
    def test_vendors_has_known_ids(self):
        """Known vendor IDs should be defined."""
        assert 1 in VENDORS
        assert 2 in VENDORS
    
    def test_vendors_has_unknown(self):
        """Unknown vendor (-1) should be defined."""
        assert -1 in VENDORS
        assert VENDORS[-1] == "Unknown"
    
    def test_vendor_1_is_cmt(self):
        """Vendor 1 should be Creative Mobile Technologies."""
        assert VENDORS[1] == "Creative Mobile Technologies"
    
    def test_vendor_2_is_curb(self):
        """Vendor 2 should be Curb Mobility."""
        assert VENDORS[2] == "Curb Mobility"
    
    def test_all_vendors_have_names(self):
        """All vendors should have non-empty names."""
        for vendor_id, name in VENDORS.items():
            assert name, f"Vendor {vendor_id} has empty name"
            assert isinstance(name, str)


class TestRateCodesMapping:
    """Tests for RATE_CODES static mapping."""
    
    def test_rate_codes_1_through_6(self):
        """Rate codes 1-6 should be defined."""
        for code in range(1, 7):
            assert code in RATE_CODES, f"Rate code {code} missing"
    
    def test_rate_code_unknown(self):
        """Unknown rate codes should be defined."""
        assert -1 in RATE_CODES
        assert RATE_CODES[-1] == "Unknown"
        assert 99 in RATE_CODES
        assert RATE_CODES[99] == "Unknown"
    
    def test_standard_rate_code(self):
        """Rate code 1 should be Standard."""
        assert RATE_CODES[1] == "Standard"
    
    def test_jfk_rate_code(self):
        """Rate code 2 should be JFK."""
        assert RATE_CODES[2] == "JFK"
    
    def test_newark_rate_code(self):
        """Rate code 3 should be Newark."""
        assert RATE_CODES[3] == "Newark"
    
    def test_all_rate_codes_have_names(self):
        """All rate codes should have non-empty names."""
        for code, name in RATE_CODES.items():
            assert name, f"Rate code {code} has empty name"


class TestPaymentTypesMapping:
    """Tests for PAYMENT_TYPES static mapping."""
    
    def test_payment_types_0_through_6(self):
        """Payment types 0-6 should be defined."""
        for ptype in range(0, 7):
            assert ptype in PAYMENT_TYPES, f"Payment type {ptype} missing"
    
    def test_payment_type_unknown(self):
        """Unknown payment type (-1) should be defined."""
        assert -1 in PAYMENT_TYPES
        assert PAYMENT_TYPES[-1] == "Unknown"
    
    def test_credit_card_payment(self):
        """Payment type 1 should be Credit card."""
        assert PAYMENT_TYPES[1] == "Credit card"
    
    def test_cash_payment(self):
        """Payment type 2 should be Cash."""
        assert PAYMENT_TYPES[2] == "Cash"
    
    def test_no_charge_payment(self):
        """Payment type 3 should be No charge."""
        assert PAYMENT_TYPES[3] == "No charge"
    
    def test_dispute_payment(self):
        """Payment type 4 should be Dispute."""
        assert PAYMENT_TYPES[4] == "Dispute"
    
    def test_all_payment_types_have_names(self):
        """All payment types should have non-empty names."""
        for ptype, name in PAYMENT_TYPES.items():
            assert name, f"Payment type {ptype} has empty name"


class TestCatalogConfiguration:
    """Tests for catalog and database configuration."""
    
    def test_raw_catalog(self):
        """Raw catalog should be 'raw'."""
        assert RAW_CATALOG == "raw"
    
    def test_raw_database(self):
        """Raw database should be 'nyc_taxi'."""
        assert RAW_DATABASE == "nyc_taxi"
    
    def test_dimensional_catalog(self):
        """Dimensional catalog should be 'dimensional'."""
        assert DIMENSIONAL_CATALOG == "dimensional"
    
    def test_dimensional_database(self):
        """Dimensional database should be 'nyc_taxi'."""
        assert DIMENSIONAL_DATABASE == "nyc_taxi"


class TestDateDimensionLogic:
    """Tests for date dimension generation logic."""
    
    def _get_date_key(self, d: date) -> int:
        """Calculate date key in YYYYMMDD format."""
        return int(d.strftime("%Y%m%d"))
    
    def _get_day_of_week(self, d: date) -> int:
        """Calculate day of week (1=Sunday, 7=Saturday)."""
        return d.isoweekday() % 7 + 1
    
    def _is_weekend(self, d: date) -> bool:
        """Check if date is weekend."""
        dow = self._get_day_of_week(d)
        return dow in (1, 7)
    
    def _get_quarter(self, d: date) -> int:
        """Calculate quarter (1-4)."""
        return (d.month - 1) // 3 + 1
    
    def test_date_key_format(self):
        """Date keys should follow YYYYMMDD format."""
        test_date = date(2024, 1, 15)
        assert self._get_date_key(test_date) == 20240115
        
        test_date2 = date(2024, 12, 31)
        assert self._get_date_key(test_date2) == 20241231
    
    def test_day_of_week_sunday(self):
        """Sunday should be day 1."""
        # Jan 14, 2024 is a Sunday
        sunday = date(2024, 1, 14)
        assert self._get_day_of_week(sunday) == 1
    
    def test_day_of_week_saturday(self):
        """Saturday should be day 7."""
        # Jan 13, 2024 is a Saturday
        saturday = date(2024, 1, 13)
        assert self._get_day_of_week(saturday) == 7
    
    def test_day_of_week_monday(self):
        """Monday should be day 2."""
        # Jan 15, 2024 is a Monday
        monday = date(2024, 1, 15)
        assert self._get_day_of_week(monday) == 2
    
    def test_is_weekend_sunday(self):
        """Sunday should be weekend."""
        sunday = date(2024, 1, 14)
        assert self._is_weekend(sunday) is True
    
    def test_is_weekend_saturday(self):
        """Saturday should be weekend."""
        saturday = date(2024, 1, 13)
        assert self._is_weekend(saturday) is True
    
    def test_is_weekend_monday(self):
        """Monday should not be weekend."""
        monday = date(2024, 1, 15)
        assert self._is_weekend(monday) is False
    
    def test_is_weekend_friday(self):
        """Friday should not be weekend."""
        friday = date(2024, 1, 19)
        assert self._is_weekend(friday) is False
    
    def test_quarter_january(self):
        """January should be Q1."""
        assert self._get_quarter(date(2024, 1, 15)) == 1
    
    def test_quarter_march(self):
        """March should be Q1."""
        assert self._get_quarter(date(2024, 3, 31)) == 1
    
    def test_quarter_april(self):
        """April should be Q2."""
        assert self._get_quarter(date(2024, 4, 1)) == 2
    
    def test_quarter_june(self):
        """June should be Q2."""
        assert self._get_quarter(date(2024, 6, 30)) == 2
    
    def test_quarter_july(self):
        """July should be Q3."""
        assert self._get_quarter(date(2024, 7, 1)) == 3
    
    def test_quarter_september(self):
        """September should be Q3."""
        assert self._get_quarter(date(2024, 9, 30)) == 3
    
    def test_quarter_october(self):
        """October should be Q4."""
        assert self._get_quarter(date(2024, 10, 1)) == 4
    
    def test_quarter_december(self):
        """December should be Q4."""
        assert self._get_quarter(date(2024, 12, 31)) == 4


class TestTimeDimensionLogic:
    """Tests for time dimension generation logic."""
    
    def _get_time_period(self, hour: int) -> str:
        """Get time period for an hour."""
        if 5 <= hour < 12:
            return "Morning"
        elif 12 <= hour < 17:
            return "Afternoon"
        elif 17 <= hour < 21:
            return "Evening"
        else:
            return "Night"
    
    def _is_rush_hour(self, hour: int) -> bool:
        """Check if hour is rush hour."""
        return (7 <= hour <= 9) or (16 <= hour <= 19)
    
    def test_time_period_morning_start(self):
        """5 AM should be Morning."""
        assert self._get_time_period(5) == "Morning"
    
    def test_time_period_morning_end(self):
        """11 AM should be Morning."""
        assert self._get_time_period(11) == "Morning"
    
    def test_time_period_afternoon_start(self):
        """12 PM should be Afternoon."""
        assert self._get_time_period(12) == "Afternoon"
    
    def test_time_period_afternoon_end(self):
        """4 PM should be Afternoon."""
        assert self._get_time_period(16) == "Afternoon"
    
    def test_time_period_evening_start(self):
        """5 PM should be Evening."""
        assert self._get_time_period(17) == "Evening"
    
    def test_time_period_evening_end(self):
        """8 PM should be Evening."""
        assert self._get_time_period(20) == "Evening"
    
    def test_time_period_night_late(self):
        """11 PM should be Night."""
        assert self._get_time_period(23) == "Night"
    
    def test_time_period_night_early(self):
        """3 AM should be Night."""
        assert self._get_time_period(3) == "Night"
    
    def test_time_period_midnight(self):
        """Midnight should be Night."""
        assert self._get_time_period(0) == "Night"
    
    def test_rush_hour_morning_7am(self):
        """7 AM should be rush hour."""
        assert self._is_rush_hour(7) is True
    
    def test_rush_hour_morning_9am(self):
        """9 AM should be rush hour."""
        assert self._is_rush_hour(9) is True
    
    def test_rush_hour_evening_4pm(self):
        """4 PM should be rush hour."""
        assert self._is_rush_hour(16) is True
    
    def test_rush_hour_evening_7pm(self):
        """7 PM should be rush hour."""
        assert self._is_rush_hour(19) is True
    
    def test_not_rush_hour_6am(self):
        """6 AM should not be rush hour."""
        assert self._is_rush_hour(6) is False
    
    def test_not_rush_hour_10am(self):
        """10 AM should not be rush hour."""
        assert self._is_rush_hour(10) is False
    
    def test_not_rush_hour_3pm(self):
        """3 PM should not be rush hour."""
        assert self._is_rush_hour(15) is False
    
    def test_not_rush_hour_8pm(self):
        """8 PM should not be rush hour."""
        assert self._is_rush_hour(20) is False
    
    def test_all_hours_have_period(self):
        """All 24 hours should have a time period."""
        for hour in range(24):
            period = self._get_time_period(hour)
            assert period in ("Morning", "Afternoon", "Evening", "Night")


class TestFactTripTransformations:
    """Tests for fact_trip transformation logic using Spark."""
    
    def test_trip_duration_calculation(self, spark_session, sample_trip_df):
        """Trip duration should be calculated in minutes."""
        # Apply the same transformation logic as build_fact_trip
        df = sample_trip_df.select(
            F.col("tpep_pickup_datetime"),
            F.col("tpep_dropoff_datetime"),
            F.round(
                (F.unix_timestamp(F.col("tpep_dropoff_datetime")) - 
                 F.unix_timestamp(F.col("tpep_pickup_datetime"))) / 60.0,
                2
            ).alias("trip_duration_minutes")
        )
        
        # First valid trip: 8:30 to 8:45 = 15 minutes
        rows = df.collect()
        assert rows[0]["trip_duration_minutes"] == 15.0
        
        # Second trip: 12:00 to 12:30 = 30 minutes
        assert rows[1]["trip_duration_minutes"] == 30.0
    
    def test_date_key_extraction(self, spark_session, sample_trip_df):
        """Date key should be extracted in YYYYMMDD format."""
        df = sample_trip_df.select(
            F.col("tpep_pickup_datetime"),
            F.date_format(F.col("tpep_pickup_datetime"), "yyyyMMdd").cast("int").alias("pickup_date_key")
        )
        
        rows = df.collect()
        # First trip: Jan 15, 2024
        assert rows[0]["pickup_date_key"] == 20240115
    
    def test_time_key_extraction(self, spark_session, sample_trip_df):
        """Time key should be the hour (0-23)."""
        df = sample_trip_df.select(
            F.col("tpep_pickup_datetime"),
            F.hour(F.col("tpep_pickup_datetime")).alias("pickup_time_key")
        )
        
        rows = df.collect()
        # First trip: 8:30 AM -> hour 8
        assert rows[0]["pickup_time_key"] == 8
        # Second trip: 12:00 PM -> hour 12
        assert rows[1]["pickup_time_key"] == 12
    
    def test_null_location_coalesce(self, spark_session, sample_trip_df):
        """NULL locations should become -1."""
        df = sample_trip_df.select(
            F.coalesce(F.col("PULocationID"), F.lit(-1)).alias("pickup_location_key"),
            F.coalesce(F.col("DOLocationID"), F.lit(-1)).alias("dropoff_location_key")
        )
        
        rows = df.collect()
        # First trip has valid locations
        assert rows[0]["pickup_location_key"] == 132
        assert rows[0]["dropoff_location_key"] == 265
        # Second trip has NULL locations -> -1
        assert rows[1]["pickup_location_key"] == -1
        assert rows[1]["dropoff_location_key"] == -1
    
    def test_data_quality_filter_negative_distance(self, spark_session, sample_trip_df):
        """Trips with negative distance should be filtered out."""
        df = sample_trip_df.filter(F.col("trip_distance") >= 0)
        
        # Original has 4 rows, one with negative distance
        assert sample_trip_df.count() == 4
        assert df.count() == 3
    
    def test_data_quality_filter_invalid_timestamps(self, spark_session, sample_trip_df):
        """Trips with dropoff before pickup should be filtered out."""
        df = sample_trip_df.filter(
            F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime")
        )
        
        # One trip has dropoff before pickup
        assert df.count() == 3
    
    def test_combined_data_quality_filters(self, spark_session, sample_trip_df):
        """Combined filters should exclude all invalid records."""
        df = sample_trip_df \
            .filter(F.col("tpep_pickup_datetime").isNotNull()) \
            .filter(F.col("tpep_dropoff_datetime").isNotNull()) \
            .filter(F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime")) \
            .filter(F.col("trip_distance") >= 0) \
            .filter(F.col("total_amount") >= 0)
        
        # Only 2 valid trips out of 4
        assert df.count() == 2
    
    def test_trip_key_hash(self, spark_session, sample_trip_df):
        """Trip key should be a hash of merge key columns."""
        df = sample_trip_df.select(
            F.hash(
                F.coalesce(F.col("VendorID"), F.lit(-1)),
                F.col("tpep_pickup_datetime"),
                F.col("tpep_dropoff_datetime"),
                F.coalesce(F.col("PULocationID"), F.lit(-1)),
                F.coalesce(F.col("DOLocationID"), F.lit(-1))
            ).alias("trip_key")
        )
        
        rows = df.collect()
        # All trip keys should be integers
        for row in rows:
            assert isinstance(row["trip_key"], int)
        
        # Trip keys should be unique (different trips have different keys)
        trip_keys = [row["trip_key"] for row in rows]
        assert len(trip_keys) == len(set(trip_keys))
