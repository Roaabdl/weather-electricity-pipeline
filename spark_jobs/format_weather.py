from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, col, to_timestamp, from_unixtime, explode, arrays_zip
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, DoubleType, IntegerType
import json
import glob
from pathlib import Path

def format_weather_data():
    """
    Transform weather data from Bronze (JSON) to Silver (Parquet)
    Normalizes timestamps to UTC and creates clean columnar format
    """
    # Initialize Spark
    spark = SparkSession.builder \
        .appName("Format Weather Data") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    print("=" * 60)
    print("SPARK JOB: Format Weather Data (Bronze → Silver)")
    print("=" * 60)
    
    # Paths
    bronze_path = "/opt/datalake/bronze/weather"
    silver_path = "/opt/datalake/silver/weather_formatted"
    
    # Find latest weather JSON file
    json_files = sorted(glob.glob(f"{bronze_path}/*.json"))
    if not json_files:
        raise FileNotFoundError("No weather data found in Bronze layer")
    
    latest_file = json_files[-1]
    print(f"Reading: {latest_file}")
    
    # Read JSON - Open-Meteo returns nested structure
    df = spark.read.option("multiline", "true").json(latest_file)
    
    # The structure is: {hourly: {time: [...], temperature_2m: [...], ...}}
    # We need to explode the arrays into rows
    hourly_df = df.select("hourly.*")
    
    # Create array of structs from parallel arrays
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
    
    # Convert timestamp string to proper timestamp
    # Open-Meteo returns ISO format: "2024-12-11T00:00"
    formatted_df = hourly_exploded \
        .withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm")) \
        .withColumn("temperature_celsius", col("temperature").cast("double")) \
        .withColumn("humidity_percent", col("humidity").cast("double")) \
        .withColumn("wind_speed_kmh", col("wind_speed").cast("double")) \
        .withColumn("precipitation_mm", col("precipitation").cast("double")) \
        .withColumn("cloud_cover_percent", col("cloud_cover").cast("int")) \
        .select(
            "timestamp",
            "temperature_celsius",
            "humidity_percent",
            "wind_speed_kmh",
            "precipitation_mm",
            "cloud_cover_percent"
        )
    
    # Add metadata columns
    formatted_df = formatted_df \
        .withColumn("location", lit("Paris, France")) \
        .withColumn("data_source", lit("Open-Meteo"))
    
    # Show sample
    print("\n✓ Sample of formatted data:")
    formatted_df.show(5, truncate=False)
    
    # Statistics
    record_count = formatted_df.count()
    print(f"\n✓ Total records: {record_count}")
    print(f"✓ Date range: {formatted_df.agg({'timestamp': 'min'}).collect()[0][0]} to {formatted_df.agg({'timestamp': 'max'}).collect()[0][0]}")
    
    # Save as Parquet in Silver layer
    Path(silver_path).mkdir(parents=True, exist_ok=True)
    
    formatted_df.write \
        .mode("overwrite") \
        .parquet(silver_path)
    
    print(f"\n✓ Weather data saved to Silver layer: {silver_path}")
    print("✓ Format: Parquet (columnar, compressed)")
    print("=" * 60)
    
    spark.stop()
    return silver_path

if __name__ == '__main__':
    format_weather_data()