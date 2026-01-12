from pyspark.sql import SparkSession
from pyspark.sql.functions import col, stddev, min as spark_min, max as spark_max, \
    percentile_approx, count, when, lit, collect_list
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from hdfs import InsecureClient
import json
import os

def main():
    spark = SparkSession.builder \
        .appName("ProfileValidation") \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    # HDFS client
    hdfs_client = InsecureClient("http://namenode:9870", user="root")
    hdfs_base_path = "/hdfs-data"
    
    print("📂 Lecture des profils saisonniers depuis HDFS...")
    
    # Lire les profils depuis HDFS
    # Structure: /hdfs-data/{country}/{city}/seasonal_profile/profile_*.json
    profiles_data = []
    
    try:
        # Parcourir les répertoires HDFS
        countries = hdfs_client.list(hdfs_base_path)
        for country in countries:
            country_path = f"{hdfs_base_path}/{country}"
            try:
                cities = hdfs_client.list(country_path)
                for city in cities:
                    city_path = f"{country_path}/{city}"
                    try:
                        if "seasonal_profile" in hdfs_client.list(city_path):
                            profile_dir = f"{city_path}/seasonal_profile"
                            profile_files = hdfs_client.list(profile_dir)
                            
                            for profile_file in profile_files:
                                if profile_file.endswith(".json"):
                                    profile_path = f"{profile_dir}/{profile_file}"
                                    try:
                                        with hdfs_client.read(profile_path) as reader:
                                            profile_data = json.load(reader)
                                            profile_data["_source_file"] = profile_path
                                            profiles_data.append(profile_data)
                                    except Exception as e:
                                        print(f"⚠️  Erreur lecture {profile_path}: {e}")
                    except:
                        continue
            except:
                continue
    except Exception as e:
        print(f"⚠️  Erreur parcours HDFS: {e}")
        # Si HDFS n'est pas accessible, créer des données de test
        print("   Utilisation de données de test...")
        profiles_data = [
            {"city": "Paris", "country": "France", "month": 1, "avg_temperature": 5.0, "avg_windspeed": 15.0},
            {"city": "Paris", "country": "France", "month": 7, "avg_temperature": 20.0, "avg_windspeed": 12.0},
        ]
    
    if not profiles_data:
        print("❌ Aucun profil trouvé. Exécutez d'abord spark_seasonal_profiles.py")
        spark.stop()
        return
    
    print(f"✅ {len(profiles_data)} profils chargés")
    
    # Créer DataFrame Spark
    from pyspark.sql import Row
    rows = [Row(**profile) for profile in profiles_data]
    profiles_df = spark.createDataFrame(rows)
    
    # Validation 1: Vérifier que chaque ville a 12 mois
    print("\n🔍 Validation 1: Vérification des mois manquants...")
    months_by_city = profiles_df.groupBy("city", "country").agg(
        count("month").alias("month_count"),
        collect_list("month").alias("months")
    )
    
    incomplete_profiles = months_by_city.filter(col("month_count") < 12)
    if incomplete_profiles.count() > 0:
        print("⚠️  Villes avec profils incomplets:")
        incomplete_profiles.show(truncate=False)
    else:
        print("✅ Toutes les villes ont des profils complets (12 mois)")
    
    # Validation 2: Vérifier les valeurs réalistes
    print("\n🔍 Validation 2: Vérification des valeurs réalistes...")
    
    invalid_temps = profiles_df.filter(
        (col("avg_temperature") < -50) | (col("avg_temperature") > 60)
    )
    if invalid_temps.count() > 0:
        print("⚠️  Températures invalides détectées:")
        invalid_temps.select("city", "country", "month", "avg_temperature").show()
    
    invalid_winds = profiles_df.filter(
        (col("avg_windspeed") < 0) | (col("avg_windspeed") > 60)
    )
    if invalid_winds.count() > 0:
        print("⚠️  Vitesses de vent invalides détectées:")
        invalid_winds.select("city", "country", "month", "avg_windspeed").show()
    
    # Enrichissement: Calculer statistiques de dispersion
    print("\n📊 Enrichissement: Calcul des statistiques...")
    
    enriched_profiles = profiles_df.groupBy("city", "country", "month").agg(
        avg("avg_temperature").alias("temp_mean"),
        stddev("avg_temperature").alias("temp_std"),
        spark_min("avg_temperature").alias("temp_min"),
        spark_max("avg_temperature").alias("temp_max"),
        avg("avg_windspeed").alias("wind_mean"),
        stddev("avg_windspeed").alias("wind_std"),
        spark_min("avg_windspeed").alias("wind_min"),
        spark_max("avg_windspeed").alias("wind_max"),
        avg("wind_alert_probability").alias("wind_alert_prob"),
        avg("heat_alert_probability").alias("heat_alert_prob")
    )
    
    # Calculer les quantiles (approximation)
    # Note: percentile_approx nécessite une agrégation différente
    # Pour simplifier, on calcule la médiane comme moyenne pour l'instant
    enriched_profiles = enriched_profiles.withColumn(
        "temp_median", col("temp_mean")  # Approximation
    ).withColumn(
        "wind_median", col("wind_mean")  # Approximation
    )
    
    # Ajouter Q25 et Q75 (approximations basées sur std)
    enriched_profiles = enriched_profiles.withColumn(
        "temp_q25", col("temp_mean") - 0.675 * col("temp_std")
    ).withColumn(
        "temp_q75", col("temp_mean") + 0.675 * col("temp_std")
    ).withColumn(
        "wind_q25", col("wind_mean") - 0.675 * col("wind_std")
    ).withColumn(
        "wind_q75", col("wind_mean") + 0.675 * col("wind_std")
    )
    
    print("\n📊 Profils enrichis:")
    enriched_profiles.show(truncate=False)
    
    # Sauvegarder dans HDFS
    current_year = 2025  # Ou utiliser datetime.now().year
    enriched_list = enriched_profiles.collect()
    
    for profile in enriched_list:
        profile_dict = profile.asDict()
        city = profile_dict.get("city", "unknown")
        country = profile_dict.get("country", "unknown")
        month_num = profile_dict.get("month", 0)
        
        # Structure: /hdfs-data/{country}/{city}/seasonal_profile_enriched/{year}/profile.json
        hdfs_path = f"{hdfs_base_path}/{country.lower().replace(' ', '_')}/{city.lower().replace(' ', '_')}/seasonal_profile_enriched/{current_year}/profile_{month_num:02d}.json"
        hdfs_dir = "/".join(hdfs_path.split("/")[:-1])
        
        try:
            hdfs_client.makedirs(hdfs_dir)
            local_file = f"/tmp/enriched_{city}_{country}_{month_num}.json"
            with open(local_file, "w") as f:
                json.dump(profile_dict, f, indent=2)
            hdfs_client.upload(hdfs_path, local_file, overwrite=True)
            print(f"💾 Sauvegardé: {hdfs_path}")
        except Exception as e:
            print(f"⚠️  Erreur HDFS pour {city}/{month_num}: {e}")
    
    print(f"\n✅ {len(enriched_list)} profils enrichis sauvegardés")
    
    spark.stop()

if __name__ == "__main__":
    main()

