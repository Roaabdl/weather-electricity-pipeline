from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, hour, dayofweek, when, round as spark_round,
    avg, max as spark_max, min as spark_min, corr
)
from pathlib import Path

def combine_weather_electricity():
    """
    Combine weather and electricity data (Silver → Gold)
    Join on timestamp and perform analysis
    """
    # Initialize Spark
    spark = SparkSession.builder \
        .appName("Combine Weather & Electricity Data") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    print("=" * 70)
    print("SPARK JOB: Combine Weather & Electricity (Silver → Gold)")
    print("=" * 70)
    
    # Paths
    weather_path = "/opt/datalake/silver/weather_formatted"
    electricity_path = "/opt/datalake/silver/electricity_formatted"
    gold_path = "/opt/datalake/gold/weather_electricity_combined"
    #kpi_path = "/opt/datalake/gold/weather_electricity_kpis"
    
    # Read Silver layer data
    print("\n📖 Reading Silver layer data...")
    weather_df = spark.read.parquet(weather_path)
    electricity_df = spark.read.parquet(electricity_path)
    
    print(f"✓ Weather records: {weather_df.count()}")
    print(f"✓ Electricity records: {electricity_df.count()}")
    
    # Join on timestamp (inner join - only matching timestamps)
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
        col("e.country")
    )
    
    # Add derived features for analysis
    print("\n⚙️ Engineering features...")
    combined_df = combined_df \
        .withColumn("hour_of_day", hour("timestamp")) \
        .withColumn("day_of_week", dayofweek("timestamp")) \
        .withColumn("country", col("e.country")) \
        .withColumn("location", col("w.location")) \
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
    print("\n✓ Sample of combined data:")
    combined_df.select(
        "timestamp", "temperature_celsius", "actual_load_mw", 
        "temperature_category", "is_peak_hour","country"
    ).show(10, truncate=False)
    
    # Statistics
    record_count = combined_df.count()
    print(f"\n📊 Combined dataset statistics:")
    print(f"✓ Total matched records: {record_count}")
    
    # Calculate correlations between ALL weather factors and load
    print(f"\n🔗 Correlation Analysis (Weather Factors ↔ Electricity Load):")
    print("=" * 60)
    
    correlations = {
        'Temperature': combined_df.stat.corr('temperature_celsius', 'actual_load_mw'),
        'Humidity': combined_df.stat.corr('humidity_percent', 'actual_load_mw'),
        'Wind Speed': combined_df.stat.corr('wind_speed_kmh', 'actual_load_mw'),
        'Precipitation': combined_df.stat.corr('precipitation_mm', 'actual_load_mw'),
        'Cloud Cover': combined_df.stat.corr('cloud_cover_percent', 'actual_load_mw')
    }
    
    for factor, corr_value in correlations.items():
        # Interpret correlation strength
        abs_corr = abs(corr_value)
        if abs_corr > 0.7:
            strength = "STRONG"
        elif abs_corr > 0.4:
            strength = "MODERATE"
        elif abs_corr > 0.2:
            strength = "WEAK"
        else:
            strength = "VERY WEAK"
        
        direction = "POSITIVE ↑" if corr_value > 0 else "NEGATIVE ↓"
        print(f"  {factor:15} ↔ Load: {corr_value:7.4f}  [{strength} {direction}]")
    
    print("=" * 60)
    
    # Summary statistics by temperature category
    print("\n📈 Electricity Load Analysis by Temperature Category:")
    print("=" * 60)
    temp_stats = combined_df.groupBy("temperature_category").agg(
        spark_round(avg("actual_load_mw"), 2).alias("avg_load_mw"),
        spark_round(spark_min("actual_load_mw"), 2).alias("min_load_mw"),
        spark_round(spark_max("actual_load_mw"), 2).alias("max_load_mw"),
        spark_round(avg("temperature_celsius"), 2).alias("avg_temp_c"),
        spark_round(avg("humidity_percent"), 2).alias("avg_humidity")
    ).orderBy("temperature_category")
    temp_stats.show(truncate=False)
    
    # Humidity analysis
    print("\n💧 Electricity Load Analysis by Humidity Level:")
    print("=" * 60)
    humidity_df = combined_df.withColumn(
        "humidity_level",
        when(col("humidity_percent") < 50, "low")
        .when(col("humidity_percent") > 80, "high")
        .otherwise("moderate")
    )
    humidity_stats = humidity_df.groupBy("humidity_level").agg(
        spark_round(avg("actual_load_mw"), 2).alias("avg_load_mw"),
        spark_round(avg("humidity_percent"), 2).alias("avg_humidity")
    ).orderBy("humidity_level")
    humidity_stats.show(truncate=False)
    
    # Wind analysis
    print("\n💨 Electricity Load Analysis by Wind Conditions:")
    print("=" * 60)
    wind_df = combined_df.withColumn(
        "wind_level",
        when(col("wind_speed_kmh") < 10, "calm")
        .when(col("wind_speed_kmh") > 30, "windy")
        .otherwise("moderate")
    )
    wind_stats = wind_df.groupBy("wind_level").agg(
        spark_round(avg("actual_load_mw"), 2).alias("avg_load_mw"),
        spark_round(avg("wind_speed_kmh"), 2).alias("avg_wind_kmh")
    ).orderBy("wind_level")
    wind_stats.show(truncate=False)
    
    # Peak vs Off-peak analysis
    print("\n⚡ Peak vs Off-peak Load Analysis:")
    print("=" * 60)
    peak_stats = combined_df.groupBy("is_peak_hour").agg(
        spark_round(avg("actual_load_mw"), 2).alias("avg_load_mw"),
        spark_round(avg("temperature_celsius"), 2).alias("avg_temp_c")
    ).orderBy("is_peak_hour")
    peak_stats.show(truncate=False)
    
    # Weekend vs Weekday analysis
    print("\n📅 Weekend vs Weekday Load Analysis:")
    print("=" * 60)
    weekend_stats = combined_df.groupBy("is_weekend").agg(
        spark_round(avg("actual_load_mw"), 2).alias("avg_load_mw"),
        spark_round(spark_max("actual_load_mw"), 2).alias("max_load_mw"),
        spark_round(spark_min("actual_load_mw"), 2).alias("min_load_mw")
    ).orderBy("is_weekend")
    weekend_stats.show(truncate=False)
    
    # Hourly pattern analysis
    print("\n🕐 Average Load by Hour of Day:")
    print("=" * 60)
    hourly_stats = combined_df.groupBy("hour_of_day").agg(
        spark_round(avg("actual_load_mw"), 2).alias("avg_load_mw")
    ).orderBy("hour_of_day")
    hourly_stats.show(24, truncate=False)

    # kpi_df = spark.createDataFrame([
    #     ("avg_load_mw", combined_df.agg(avg("actual_load_mw")).first()[0]),
    #     ("max_load_mw", combined_df.agg(spark_max("actual_load_mw")).first()[0]),
    #     ("min_load_mw", combined_df.agg(spark_min("actual_load_mw")).first()[0]),
    #     ("temp_load_corr", correlations["Temperature"]),
    #     ("humidity_load_corr", correlations["Humidity"]),
    #     ("wind_load_corr", correlations["Wind Speed"]),
    # ], ["metric_name", "metric_value"]) \
    # .withColumn("metric_value", spark_round(col("metric_value"), 4))

    # kpi_df.write \
    #     .mode("overwrite") \
    #     .parquet(kpi_path)
    
    # Save to Gold layer
    print(f"\n💾 Saving combined data to Gold layer...")
    Path(gold_path).mkdir(parents=True, exist_ok=True)
    
    combined_df.write \
        .mode("overwrite") \
        .parquet(gold_path)
    
    print(f"✓ Combined data saved: {gold_path}")
    print("✓ Format: Parquet (columnar, compressed)")
    print("\n" + "=" * 70)
    print("✅ GOLD LAYER READY FOR ELASTICSEARCH INDEXING")
    print("=" * 70)
    
    spark.stop()
    return gold_path

if __name__ == '__main__':
    combine_weather_electricity()