from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max as spark_max, min as spark_min, avg, sum as spark_sum, \
    when, count, to_date
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, DateType
from hdfs import InsecureClient
import json

def main():
    spark = SparkSession.builder \
        .appName("WeatherRecordsDetection") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    # HDFS client
    hdfs_client = InsecureClient("http://namenode:9870", user="root")
    hdfs_base_path = "/hdfs-data"
    
    # Lire les données historiques depuis HDFS
    # Structure attendue: /hdfs-data/{country}/{city}/weather_history_raw/
    print("📂 Lecture des données historiques depuis HDFS...")
    
    # Pour cet exemple, on lit depuis Kafka (weather_history_raw)
    # En production, on lirait depuis HDFS
    schema = StructType([
        StructField("date", StringType()),
        StructField("city", StringType()),
        StructField("country", StringType()),
        StructField("temperature_max", DoubleType()),
        StructField("temperature_min", DoubleType()),
        StructField("windspeed_max", DoubleType()),
        StructField("precipitation", DoubleType())
    ])
    
    # Lire depuis Kafka (ou HDFS selon la configuration)
    df = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "weather_history_raw") \
        .option("startingOffsets", "earliest") \
        .load()
    
    # Parser JSON
    from pyspark.sql.functions import from_json
    json_df = df.selectExpr("CAST(value AS STRING) as json")
    weather_df = json_df.select(from_json(col("json"), schema).alias("data")).select("data.*")
    weather_df = weather_df.withColumn("date", to_date(col("date"), "yyyy-MM-dd"))
    
    print(f"✅ {weather_df.count()} enregistrements chargés")
    
    # Calculer les records par ville
    records_by_city = weather_df.groupBy("city", "country").agg(
        spark_max("temperature_max").alias("max_temp"),
        spark_min("temperature_min").alias("min_temp"),
        spark_max("windspeed_max").alias("max_wind"),
        spark_max("precipitation").alias("max_precipitation"),
        avg("precipitation").alias("avg_precipitation")
    )
    
    # Trouver les dates correspondantes
    # Jour le plus chaud
    hottest_days = weather_df.join(
        records_by_city.select("city", "country", "max_temp"),
        ["city", "country"]
    ).filter(col("temperature_max") == col("max_temp")) \
     .select("city", "country", "date", "temperature_max") \
     .withColumnRenamed("date", "hottest_day") \
     .withColumnRenamed("temperature_max", "hottest_temp")
    
    # Jour le plus froid
    coldest_days = weather_df.join(
        records_by_city.select("city", "country", "min_temp"),
        ["city", "country"]
    ).filter(col("temperature_min") == col("min_temp")) \
     .select("city", "country", "date", "temperature_min") \
     .withColumnRenamed("date", "coldest_day") \
     .withColumnRenamed("temperature_min", "coldest_temp")
    
    # Rafale de vent la plus forte
    windiest_days = weather_df.join(
        records_by_city.select("city", "country", "max_wind"),
        ["city", "country"]
    ).filter(col("windspeed_max") == col("max_wind")) \
     .select("city", "country", "date", "windspeed_max") \
     .withColumnRenamed("date", "windiest_day") \
     .withColumnRenamed("windspeed_max", "max_wind_speed")
    
    # Période la plus pluvieuse (fenêtre glissante de 7 jours)
    window_spec = Window.partitionBy("city", "country").orderBy("date").rowsBetween(-6, 0)
    weather_df_with_weekly = weather_df.withColumn(
        "weekly_precipitation",
        spark_sum("precipitation").over(window_spec)
    )
    
    max_weekly_precip = weather_df_with_weekly.groupBy("city", "country").agg(
        spark_max("weekly_precipitation").alias("max_weekly_precip")
    )
    
    rainiest_periods = weather_df_with_weekly.join(
        max_weekly_precip,
        ["city", "country"]
    ).filter(col("weekly_precipitation") == col("max_weekly_precip")) \
     .select("city", "country", "date", "weekly_precipitation") \
     .withColumnRenamed("date", "rainiest_period_end") \
     .withColumnRenamed("weekly_precipitation", "max_weekly_rain")
    
    # Combiner tous les records
    records = hottest_days.join(coldest_days, ["city", "country"], "outer") \
                          .join(windiest_days, ["city", "country"], "outer") \
                          .join(rainiest_periods, ["city", "country"], "outer") \
                          .join(records_by_city.select("city", "country", "max_wind", "max_precipitation"), 
                                ["city", "country"], "outer")
    
    print("\n📊 Records climatiques détectés:")
    records.show(truncate=False)
    
    # Envoyer dans Kafka
    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    
    records_list = records.collect()
    for record in records_list:
        record_dict = record.asDict()
        # Nettoyer les valeurs None
        record_dict = {k: v for k, v in record_dict.items() if v is not None}
        record_dict["record_type"] = "climate_records"
        
        producer.send("weather_records", record_dict)
        print(f"✅ Record envoyé pour {record_dict.get('city')}, {record_dict.get('country')}")
    
    producer.flush()
    producer.close()
    
    # Sauvegarder dans HDFS
    for record in records_list:
        record_dict = record.asDict()
        city = record_dict.get("city", "unknown")
        country = record_dict.get("country", "unknown")
        
        hdfs_path = f"{hdfs_base_path}/{country.lower().replace(' ', '_')}/{city.lower().replace(' ', '_')}/weather_records.json"
        hdfs_dir = "/".join(hdfs_path.split("/")[:-1])
        
        try:
            hdfs_client.makedirs(hdfs_dir)
            local_file = f"/tmp/records_{city}_{country}.json"
            with open(local_file, "w") as f:
                json.dump(record_dict, f)
            hdfs_client.upload(hdfs_path, local_file, overwrite=True)
            print(f"💾 Sauvegardé dans HDFS: {hdfs_path}")
        except Exception as e:
            print(f"⚠️  Erreur HDFS pour {city}: {e}")
    
    spark.stop()
    print("\n✅ Job terminé!")

if __name__ == "__main__":
    main()

