from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, month, year, when, lit, sum as spark_sum
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, DateType
from hdfs import InsecureClient
import json
from datetime import datetime

def main():
    spark = SparkSession.builder \
        .appName("SeasonalProfiles") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    # HDFS client
    hdfs_client = InsecureClient("http://namenode:9870", user="root")
    hdfs_base_path = "/hdfs-data"
    
    # Schéma pour les données historiques
    schema = StructType([
        StructField("date", StringType()),
        StructField("city", StringType()),
        StructField("country", StringType()),
        StructField("temperature_max", DoubleType()),
        StructField("temperature_min", DoubleType()),
        StructField("windspeed_max", DoubleType()),
        StructField("precipitation", DoubleType())
    ])
    
    print("📂 Lecture des données historiques...")
    
    # Lire depuis Kafka
    df = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "weather_history_raw") \
        .option("startingOffsets", "earliest") \
        .load()
    
    from pyspark.sql.functions import from_json, to_date
    json_df = df.selectExpr("CAST(value AS STRING) as json")
    weather_df = json_df.select(from_json(col("json"), schema).alias("data")).select("data.*")
    weather_df = weather_df.withColumn("date", to_date(col("date"), "yyyy-MM-dd")) \
                           .withColumn("month", month(col("date"))) \
                           .withColumn("year", year(col("date")))
    
    # Calculer température moyenne (moyenne de max et min)
    weather_df = weather_df.withColumn(
        "temperature_avg",
        (col("temperature_max") + col("temperature_min")) / 2
    )
    
    # Définir les alertes pour calculer les probabilités
    # Vent: level_1 (10-20) ou level_2 (>20)
    # Chaleur: level_1 (25-35) ou level_2 (>35)
    weather_df = weather_df.withColumn(
        "wind_alert",
        when(col("windspeed_max") >= 10, 1).otherwise(0)
    ).withColumn(
        "heat_alert",
        when(col("temperature_avg") >= 25, 1).otherwise(0)
    )
    
    print(f"✅ {weather_df.count()} enregistrements chargés")
    
    # Calculer les profils saisonniers par ville et mois
    seasonal_profiles = weather_df.groupBy("city", "country", "month").agg(
        avg("temperature_avg").alias("avg_temperature"),
        avg("temperature_max").alias("avg_temp_max"),
        avg("temperature_min").alias("avg_temp_min"),
        avg("windspeed_max").alias("avg_windspeed"),
        avg("precipitation").alias("avg_precipitation"),
        count("*").alias("data_points"),
        spark_sum("wind_alert").alias("wind_alert_count"),
        spark_sum("heat_alert").alias("heat_alert_count")
    )
    
    # Calculer les probabilités d'alerte
    seasonal_profiles = seasonal_profiles.withColumn(
        "wind_alert_probability",
        col("wind_alert_count") / col("data_points")
    ).withColumn(
        "heat_alert_probability",
        col("heat_alert_count") / col("data_points")
    )
    
    # Ajouter le nom du mois
    month_names = {
        1: "January", 2: "February", 3: "March", 4: "April",
        5: "May", 6: "June", 7: "July", 8: "August",
        9: "September", 10: "October", 11: "November", 12: "December"
    }
    
    from pyspark.sql.functions import udf
    from pyspark.sql.types import StringType
    
    def get_month_name(month_num):
        return month_names.get(month_num, f"Month_{month_num}")
    
    get_month_name_udf = udf(get_month_name, StringType())
    seasonal_profiles = seasonal_profiles.withColumn("month_name", get_month_name_udf(col("month")))
    
    print("\n📊 Profils saisonniers calculés:")
    seasonal_profiles.orderBy("city", "country", "month").show(truncate=False)
    
    # Sauvegarder dans HDFS par ville
    profiles_list = seasonal_profiles.collect()
    
    for profile in profiles_list:
        profile_dict = profile.asDict()
        city = profile_dict.get("city", "unknown")
        country = profile_dict.get("country", "unknown")
        month_num = profile_dict.get("month", 0)
        
        # Structure: /hdfs-data/{country}/{city}/seasonal_profile/profile.json
        hdfs_path = f"{hdfs_base_path}/{country.lower().replace(' ', '_')}/{city.lower().replace(' ', '_')}/seasonal_profile/profile_{month_num:02d}.json"
        hdfs_dir = "/".join(hdfs_path.split("/")[:-1])
        
        try:
            hdfs_client.makedirs(hdfs_dir)
            local_file = f"/tmp/profile_{city}_{country}_{month_num}.json"
            with open(local_file, "w") as f:
                json.dump(profile_dict, f, indent=2)
            hdfs_client.upload(hdfs_path, local_file, overwrite=True)
        except Exception as e:
            print(f"⚠️  Erreur HDFS pour {city}/{month_num}: {e}")
    
    print(f"\n✅ {len(profiles_list)} profils saisonniers sauvegardés dans HDFS")
    
    spark.stop()

if __name__ == "__main__":
    main()

