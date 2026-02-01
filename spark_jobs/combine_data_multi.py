from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, dayofweek, when, round as spark_round
from pathlib import Path
import sys

def combine_weather_electricity(country_code='FR'):
    """
    Combine weather and electricity data (Silver → Gold)
    Supports multi-country processing
    """
    spark = SparkSession.builder \
        .appName(f"Combine Weather & Electricity - {country_code}") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    print("=" * 70)
    print(f"SPARK JOB: Combine Weather & Electricity - {country_code}")
    print("=" * 70)
    
    # Country-specific paths
    weather_path = f"/opt/datalake/silver/weather_formatted/{country_code}"
    electricity_path = f"/opt/datalake/silver/electricity_formatted/{country_code}"
    gold_path = f"/opt/datalake/gold/weather_electricity_combined/{country_code}"
    
    # Read Silver layer data
    print(f"\n📖 Reading Silver layer data for {country_code}...")
    
    try:
        weather_df = spark.read.parquet(weather_path)
        electricity_df = spark.read.parquet(electricity_path)
    except Exception as e:
        print(f"⚠️ Error reading data for {country_code}: {e}")
        spark.stop()
        return None
    
    print(f"✓ Weather records: {weather_df.count()}")
    print(f"✓ Electricity records: {electricity_df.count()}")
    
    # Join on timestamp
    print("\n🔗 Joining datasets on timestamp...")
    combined_df = weather_df.alias("w").join(
        electricity_df.alias("e"),
        col("w.timestamp") == col("e.timestamp"),
        "inner"
    ).select(
        col("w.timestamp"),
        col("w.temperature_celsius"),
        col("w.humidity_percent"),
        col("w.wind_speed_kmh"),
        col("w.precipitation_mm"),
        col("w.cloud_cover_percent"),
        col("e.actual_load_mw"),
        col("e.actual_load_gw"),
        col("w.location"),
        col("w.country"), # wasted 3 hours of my life on a typo here
        col("e.country_code")
    )
    
    # Add derived features
    print("\n⚙️ Engineering features...")
    combined_df = combined_df \
        .withColumn("hour_of_day", hour("timestamp")) \
        .withColumn("day_of_week", dayofweek("timestamp")) \
        .withColumn(
            "temperature_category",
            when(col("temperature_celsius") < 5, "cold")
            .when(col("temperature_celsius") > 25, "hot")
            .otherwise("moderate")
        ) \
        .withColumn(
            "is_peak_hour",
            when((col("hour_of_day") >= 8) & (col("hour_of_day") <= 20), True)
            .otherwise(False)
        ) \
        .withColumn(
            "is_weekend",
            when(col("day_of_week").isin([1, 7]), True)
            .otherwise(False)
        )
    
    # Show sample
    print(f"\n✓ Sample of combined data for {country_code}:")
    combined_df.select(
        "timestamp", "country", "temperature_celsius", "actual_load_mw"
    ).show(5, truncate=False)
    
    # Statistics
    record_count = combined_df.count()
    print(f"\n📊 Total matched records for {country_code}: {record_count}")
    
    # Save to Gold layer
    print(f"\n💾 Saving combined data to Gold layer...")
    Path(gold_path).mkdir(parents=True, exist_ok=True)
    
    combined_df.write \
        .mode("overwrite") \
        .parquet(gold_path)
    
    print(f"✓ Combined data saved: {gold_path}")
    print("=" * 70)
    
    spark.stop()
    return gold_path

if __name__ == '__main__':
    # Get country code from command line argument
    country_code = sys.argv[1] if len(sys.argv) > 1 else 'FR'
    combine_weather_electricity(country_code)