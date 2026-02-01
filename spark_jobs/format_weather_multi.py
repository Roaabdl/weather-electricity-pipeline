from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, col, to_timestamp, explode, arrays_zip
import glob
from pathlib import Path
import sys

def format_weather_data(country_code='FR'):
    """
    Transform weather data from Bronze (JSON) to Silver (Parquet)
    Supports multi-country processing
    """
    spark = SparkSession.builder \
        .appName(f"Format Weather Data - {country_code}") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    print("=" * 60)
    print(f"SPARK JOB: Format Weather Data (Bronze → Silver) - {country_code}")
    print("=" * 60)
    
    # Country-specific paths
    bronze_path = f"/opt/datalake/bronze/weather/{country_code}"
    silver_path = f"/opt/datalake/silver/weather_formatted/{country_code}"
    
    # Find latest weather JSON file
    json_files = sorted(glob.glob(f"{bronze_path}/*.json"))
    if not json_files:
        print(f"⚠️ No weather data found for {country_code} in {bronze_path}")
        spark.stop()
        return None
    
    latest_file = json_files[-1]
    print(f"Reading: {latest_file}")
    
    # Read JSON
    df = spark.read.option("multiline", "true").json(latest_file)
    
    # Extract metadata
    metadata = df.select("metadata.*").first()
    country_name = metadata['country'] if metadata and 'country' in metadata.asDict() else country_code
    city = metadata['city'] if metadata and 'city' in metadata.asDict() else "Unknown"
    
    # Process hourly data
    hourly_df = df.select("hourly.*")
    
    hourly_exploded = hourly_df.select(
        explode(
            arrays_zip(
                col("time").alias("timestamp"),
                col("temperature_2m").alias("temperature"),
                col("relative_humidity_2m").alias("humidity"),
                col("wind_speed_10m").alias("wind_speed"),
                col("precipitation").alias("precipitation"),
                col("cloud_cover").alias("cloud_cover")
            )
        ).alias("data")
    ).select("data.*")
    
    # Convert and add metadata
    formatted_df = hourly_exploded \
        .withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm")) \
        .withColumn("temperature_celsius", col("temperature").cast("double")) \
        .withColumn("humidity_percent", col("humidity").cast("double")) \
        .withColumn("wind_speed_kmh", col("wind_speed").cast("double")) \
        .withColumn("precipitation_mm", col("precipitation").cast("double")) \
        .withColumn("cloud_cover_percent", col("cloud_cover").cast("int")) \
        .withColumn("location", lit(f"{city}, {country_name}")) \
        .withColumn("country", lit(country_name)) \
        .withColumn("country_code", lit(country_code)) \
        .withColumn("data_source", lit("Open-Meteo")) \
        .select(
            "timestamp",
            "temperature_celsius",
            "humidity_percent",
            "wind_speed_kmh",
            "precipitation_mm",
            "cloud_cover_percent",
            "location",
            "country",
            "country_code",
            "data_source"
        )
    
    # Show sample
    print(f"\n✓ Sample of formatted data for {country_code}:")
    formatted_df.show(5, truncate=False)
    
    # Statistics
    record_count = formatted_df.count()
    print(f"\n✓ Total records: {record_count}")
    
    # Save as Parquet
    Path(silver_path).mkdir(parents=True, exist_ok=True)
    
    formatted_df.write \
        .mode("overwrite") \
        .parquet(silver_path)
    
    print(f"\n✓ Weather data saved to Silver layer: {silver_path}")
    print("=" * 60)
    
    spark.stop()
    return silver_path

if __name__ == '__main__':
    # Get country code from command line argument
    country_code = sys.argv[1] if len(sys.argv) > 1 else 'FR'
    format_weather_data(country_code)