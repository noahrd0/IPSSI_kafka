from pyspark.sql import SparkSession
from pyspark.sql.functions import col, abs as spark_abs, when, lit, month, \
    from_json, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, TimestampType
from hdfs import InsecureClient
import json
from datetime import datetime

def main():
    spark = SparkSession.builder \
        .appName("AnomalyDetection") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    # HDFS client
    hdfs_client = InsecureClient("http://namenode:9870", user="root")
    hdfs_base_path = "/hdfs-data"
    
    print("📂 Chargement des profils saisonniers depuis HDFS...")
    
    # Charger les profils enrichis depuis HDFS
    profiles_data = {}
    
    try:
        countries = hdfs_client.list(hdfs_base_path)
        for country in countries:
            country_path = f"{hdfs_base_path}/{country}"
            try:
                cities = hdfs_client.list(country_path)
                for city in cities:
                    city_path = f"{country_path}/{city}"
                    try:
                        if "seasonal_profile_enriched" in hdfs_client.list(city_path):
                            profile_dir = f"{city_path}/seasonal_profile_enriched"
                            years = hdfs_client.list(profile_dir)
                            if years:
                                year_dir = f"{profile_dir}/{years[0]}"  # Prendre la première année
                                profile_files = hdfs_client.list(year_dir)
                                
                                key = f"{country}/{city}"
                                profiles_data[key] = {}
                                
                                for profile_file in profile_files:
                                    if profile_file.endswith(".json"):
                                        profile_path = f"{year_dir}/{profile_file}"
                                        try:
                                            with hdfs_client.read(profile_path) as reader:
                                                profile_data = json.load(reader)
                                                month_num = profile_data.get("month")
                                                if month_num:
                                                    profiles_data[key][month_num] = profile_data
                                        except Exception as e:
                                            print(f"⚠️  Erreur lecture {profile_path}: {e}")
                    except:
                        continue
            except:
                continue
    except Exception as e:
        print(f"⚠️  Erreur parcours HDFS: {e}")
        print("   Utilisation de profils de test...")
        profiles_data = {
            "France/Paris": {
                1: {"temp_mean": 5.0, "temp_std": 2.0, "wind_mean": 15.0, "wind_std": 3.0},
                7: {"temp_mean": 20.0, "temp_std": 3.0, "wind_mean": 12.0, "wind_std": 2.0}
            }
        }
    
    if not profiles_data:
        print("❌ Aucun profil trouvé. Exécutez d'abord spark_profile_validation.py")
        spark.stop()
        return
    
    print(f"✅ {len(profiles_data)} villes avec profils chargées")
    
    # Schéma pour les données temps réel
    realtime_schema = StructType([
        StructField("temperature", DoubleType()),
        StructField("windspeed", DoubleType()),
        StructField("city", StringType()),
        StructField("country", StringType()),
        StructField("time", StringType()),
        StructField("wind_alert_level", StringType()),
        StructField("heat_alert_level", StringType())
    ])
    
    print("\n📡 Lecture du flux temps réel depuis Kafka...")
    
    # Lire le flux temps réel
    realtime_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "weather_transformed") \
        .option("startingOffsets", "latest") \
        .load()
    
    json_df = realtime_stream.selectExpr("CAST(value AS STRING) as json")
    realtime_df = json_df.select(from_json(col("json"), realtime_schema).alias("data")).select("data.*")
    realtime_df = realtime_df.withColumn("event_time", to_timestamp(col("time"))) \
                             .withColumn("current_month", month(col("event_time")))
    
    # Fonction pour détecter les anomalies
    def detect_anomalies(batch_df, batch_id):
        anomalies_list = []
        
        for row in batch_df.collect():
            city = row.city
            country = row.country
            key = f"{country}/{city}"
            current_month = row.current_month
            
            if key not in profiles_data or current_month not in profiles_data[key]:
                continue
            
            profile = profiles_data[key][current_month]
            temp_observed = row.temperature
            wind_observed = row.windspeed
            temp_expected = profile.get("temp_mean", 0)
            temp_std = profile.get("temp_std", 0)
            wind_expected = profile.get("wind_mean", 0)
            wind_std = profile.get("wind_std", 0)
            
            # Détection d'anomalies
            temp_diff = abs(temp_observed - temp_expected) if temp_observed and temp_expected else 0
            wind_diff = abs(wind_observed - wind_expected) if wind_observed and wind_expected else 0
            
            is_anomaly = False
            anomaly_type = None
            variable = None
            
            # Anomalie température: écart > 5°C
            if temp_diff > 5:
                is_anomaly = True
                if temp_observed > temp_expected:
                    anomaly_type = "heat_wave"
                else:
                    anomaly_type = "cold_wave"
                variable = "temperature"
            
            # Anomalie vent: dépasse 2 écarts-types
            if wind_observed > (wind_expected + 2 * wind_std):
                is_anomaly = True
                anomaly_type = "wind_storm"
                variable = "windspeed"
            
            if is_anomaly:
                anomaly_record = {
                    "city": city,
                    "country": country,
                    "event_time": row.time,
                    "variable": variable,
                    "observed_value": temp_observed if variable == "temperature" else wind_observed,
                    "expected_value": temp_expected if variable == "temperature" else wind_expected,
                    "anomaly_type": anomaly_type,
                    "month": current_month
                }
                anomalies_list.append(anomaly_record)
        
        # Envoyer les anomalies dans Kafka
        if anomalies_list:
            from kafka import KafkaProducer
            producer = KafkaProducer(
                bootstrap_servers="kafka:9092",
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            
            for anomaly in anomalies_list:
                producer.send("weather_anomalies", anomaly)
                print(f"🚨 Anomalie détectée: {anomaly['city']} - {anomaly['anomaly_type']}")
            
            producer.flush()
            producer.close()
            
            # Sauvegarder dans HDFS
            for anomaly in anomalies_list:
                city = anomaly["city"]
                country = anomaly["country"]
                year = datetime.now().year
                month_num = anomaly["month"]
                
                hdfs_path = f"{hdfs_base_path}/{country.lower().replace(' ', '_')}/{city.lower().replace(' ', '_')}/anomalies/{year}/{month_num:02d}/anomalies.json"
                hdfs_dir = "/".join(hdfs_path.split("/")[:-1])
                
                try:
                    hdfs_client.makedirs(hdfs_dir)
                    local_file = f"/tmp/anomaly_{city}_{country}_{datetime.now().timestamp()}.json"
                    with open(local_file, "w") as f:
                        json.dump(anomaly, f)
                    hdfs_client.upload(hdfs_path, local_file, overwrite=False, append=True)
                except Exception as e:
                    print(f"⚠️  Erreur HDFS: {e}")
    
    # Traiter le flux en streaming
    print("\n🔍 Détection d'anomalies en cours...")
    
    query = realtime_df.writeStream \
        .foreachBatch(detect_anomalies) \
        .outputMode("update") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    print("✅ Détection d'anomalies démarrée. Appuyez sur Ctrl+C pour arrêter.")
    
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n⏹️  Arrêt de la détection d'anomalies...")
        query.stop()
    
    spark.stop()

if __name__ == "__main__":
    main()

