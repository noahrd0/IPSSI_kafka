from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, count
from pyspark.sql.types import StructType, StructField, DoubleType, BooleanType, StringType, TimestampType

def main():
    spark = SparkSession.builder \
        .appName("WeatherAggregation") \
        .master("local[*]") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4"
        ) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("event_time", TimestampType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("windspeed", DoubleType(), True),
        StructField("wind_alert_level", StringType(), True),
        StructField("heat_alert_level", StringType(), True),
        StructField("city", StringType(), True),
        StructField("country", StringType(), True),
        StructField("time", StringType(), True)
    ])

    raw_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "weather_transformed") \
        .option("startingOffsets", "latest") \
        .load()

    json_df = raw_df.selectExpr("CAST(value AS STRING) as json")
    parsed = json_df.select(from_json(col("json"), schema).alias("data")).select("data.*")
    
    # Utiliser event_time si disponible, sinon convertir time
    if "event_time" not in parsed.columns:
        parsed = parsed.withColumn("event_time", col("time").cast(TimestampType()))

    # Compter les alertes level_1 et level_2
    agg = parsed.groupBy(
        window(col("event_time"), "1 minute")
    ).agg(
        avg("temperature").alias("avg_temp_c"),
        count(when(col("wind_alert_level").isin(["level_1", "level_2"]), 1)).alias("wind_alert_count"),
        count(when(col("heat_alert_level").isin(["level_1", "level_2"]), 1)).alias("heat_alert_count")
    )

    # Écrire les résultats dans la console en streaming
    query = agg.writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    query.awaitTermination()

if __name__ == "__main__":
    main()
