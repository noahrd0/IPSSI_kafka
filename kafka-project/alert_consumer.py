from kafka import KafkaConsumer
import json
from hdfs import InsecureClient
import os

# Kafka and HDFS config
KAFKA_TOPIC = "weather_transformed"
KAFKA_BROKER = "kafka:9092"  # Docker service name
HDFS_BASE_DIR = "/hdfs-data"
LOCAL_TMP_DIR = "/tmp/alerts"

# HDFS client (assuming default webhdfs port 9870 on NameNode)
HDFS_CLIENT = InsecureClient("http://namenode:9870", user="root")

def get_hdfs_path(country, city):
    """Construire le chemin HDFS organisé par pays/ville"""
    # Normaliser les noms pour éviter les caractères spéciaux
    country_clean = country.replace(" ", "_").lower()
    city_clean = city.replace(" ", "_").lower()
    return f"{HDFS_BASE_DIR}/{country_clean}/{city_clean}/alerts.json"

def main():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    os.makedirs(LOCAL_TMP_DIR, exist_ok=True)
    print("Alert consumer started...")

    # Buffer pour regrouper les alertes par ville/pays
    alerts_buffer = {}

    for msg in consumer:
        record = msg.value
        
        # Vérifier les alertes de vent ou chaleur (level_1 ou level_2)
        wind_alert = record.get("wind_alert_level", "level_0")
        heat_alert = record.get("heat_alert_level", "level_0")
        is_alert = wind_alert in ["level_1", "level_2"] or heat_alert in ["level_1", "level_2"]
        
        if is_alert:
            country = record.get("country", "Unknown")
            city = record.get("city", "Unknown")
            
            print(f"⚠️ Alert detected - {city}, {country}: wind={wind_alert}, heat={heat_alert}")
            
            # Créer une clé unique pour cette ville/pays
            key = f"{country}/{city}"
            
            # Ajouter à la buffer
            if key not in alerts_buffer:
                alerts_buffer[key] = {
                    "country": country,
                    "city": city,
                    "alerts": []
                }
            
            alerts_buffer[key]["alerts"].append(record)
            
            # Écrire dans HDFS toutes les 10 alertes ou toutes les 30 secondes
            if len(alerts_buffer[key]["alerts"]) >= 10:
                hdfs_path = get_hdfs_path(country, city)
                local_file = f"{LOCAL_TMP_DIR}/{key.replace('/', '_')}_alerts.json"
                
                # Écrire localement
                with open(local_file, "w") as f:
                    for alert in alerts_buffer[key]["alerts"]:
                        f.write(json.dumps(alert) + "\n")
                
                # Créer le répertoire HDFS si nécessaire
                hdfs_dir = "/".join(hdfs_path.split("/")[:-1])
                HDFS_CLIENT.makedirs(hdfs_dir)
                
                # Upload vers HDFS
                HDFS_CLIENT.upload(hdfs_path, local_file, overwrite=False, append=True)
                print(f"✅ Saved {len(alerts_buffer[key]['alerts'])} alerts to {hdfs_path}")
                
                # Réinitialiser le buffer pour cette ville
                alerts_buffer[key]["alerts"] = []

if __name__ == "__main__":
    main()
