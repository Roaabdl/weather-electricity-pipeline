from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, col, to_timestamp, round as spark_round, explode
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import glob
from pathlib import Path
import sys


# def format_electricity_data():
#     """
#     Transform electricity data from Bronze (JSON) to Silver (Parquet)
#     Normalizes timestamps and standardizes units
#     """
#     # Initialize Spark
#     spark = SparkSession.builder \
#         .appName("Format Electricity Data") \
#         .config("spark.sql.adaptive.enabled", "true") \
#         .getOrCreate()
    
#     print("=" * 60)
#     print("SPARK JOB: Format Electricity Data (Bronze → Silver)")
#     print("=" * 60)
    
#     # Paths
#     bronze_path = "/opt/datalake/bronze/electricity"
#     silver_path = "/opt/datalake/silver/electricity_formatted"
    
#     # Find latest electricity JSON file
#     json_files = sorted(glob.glob(f"{bronze_path}/*.json"))
#     if not json_files:
#         raise FileNotFoundError("No electricity data found in Bronze layer")
    
#     latest_file = json_files[-1]
#     print(f"Reading: {latest_file}")
    
#     # Read JSON - our entsoe-py script creates {metadata: {...}, data: [...]}
#     df = spark.read.option("multiline", "true").json(latest_file)
    
#     # Extract the data array
#     data_df = df.select(explode(col("data")).alias("record")).select("record.*")
    
#     # The data has: timestamp (string), actual_load_mw (double)
#     # Convert timestamp string to proper timestamp
#     formatted_df = data_df \
#         .withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ssZ")) \
#         .withColumn("actual_load_mw", col("actual_load_mw").cast("double")) \
#         .withColumn("actual_load_gw", spark_round(col("actual_load_mw") / 1000, 2))
    
#     # Add metadata columns
#     formatted_df = formatted_df \
#         .withColumn("country", lit("France")) \
#         .withColumn("data_source", lit("ENTSO-E")) \
#         .select(
#             "timestamp",
#             "actual_load_mw",
#             "actual_load_gw",
#             "country",
#             "data_source"
#         )
    
#     # Show sample
#     print("\n✓ Sample of formatted data:")
#     formatted_df.show(5, truncate=False)
    
#     # Statistics
#     record_count = formatted_df.count()
#     print(f"\n✓ Total records: {record_count}")
#     print(f"✓ Date range: {formatted_df.agg({'timestamp': 'min'}).collect()[0][0]} to {formatted_df.agg({'timestamp': 'max'}).collect()[0][0]}")
#     print(f"✓ Load range: {formatted_df.agg({'actual_load_mw': 'min'}).collect()[0][0]:.0f} - {formatted_df.agg({'actual_load_mw': 'max'}).collect()[0][0]:.0f} MW")
    
#     # Save as Parquet in Silver layer
#     Path(silver_path).mkdir(parents=True, exist_ok=True)
    
#     formatted_df.write \
#         .mode("overwrite") \
#         .parquet(silver_path)
    
#     print(f"\n✓ Electricity data saved to Silver layer: {silver_path}")
#     print("✓ Format: Parquet (columnar, compressed)")
#     print("=" * 60)
    
#     spark.stop()

def format_electricity_data(country_code):
    spark = SparkSession.builder \
        .appName(f"Format Electricity {country_code}") \
        .getOrCreate()

    bronze_path = f"/opt/datalake/bronze/electricity/{country_code}"
    silver_path = f"/opt/datalake/silver/electricity_formatted/{country_code}"

    json_files = sorted(glob.glob(f"{bronze_path}/*.json"))
    if not json_files:
        raise FileNotFoundError(f"No Bronze electricity data for {country_code}")

    df = spark.read.option("multiline", "true").json(json_files[-1])

    data_df = df.select(explode(col("data")).alias("r")).select("r.*")

    formatted_df = data_df \
        .withColumn("timestamp", to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ssZ")) \
        .withColumn("actual_load_mw", col("actual_load_mw").cast("double")) \
        .withColumn("actual_load_gw", spark_round(col("actual_load_mw") / 1000, 2)) \
        .withColumn("country_code", lit(country_code))

    formatted_df.write.mode("overwrite").parquet(silver_path)

    spark.stop()

    return silver_path

if __name__ == '__main__':
    country_code = sys.argv[1] if len(sys.argv) > 1 else 'FR'
    format_electricity_data(country_code)