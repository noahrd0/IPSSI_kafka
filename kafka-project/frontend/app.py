from flask import Flask, render_template, jsonify
from kafka import KafkaConsumer
from hdfs import InsecureClient
import json
import os
from datetime import datetime

app = Flask(__name__)

# Configuration
KAFKA_BROKER = "kafka:9092"
HDFS_CLIENT = InsecureClient("http://namenode:9870", user="root")
HDFS_BASE_PATH = "/hdfs-data"

def get_latest_weather():
    """Récupérer les dernières données météo depuis Kafka"""
    consumer = KafkaConsumer(
        "weather_transformed",
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=3000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )
    
    latest_data = []
    try:
        # Lire tous les messages disponibles
        for msg in consumer:
            latest_data.append(msg.value)
            if len(latest_data) >= 50:  # Limiter à 50 messages
                break
        # Garder seulement les 10 derniers
        latest_data = latest_data[-10:] if len(latest_data) > 10 else latest_data
    except Exception as e:
        print(f"Erreur lecture Kafka: {e}")
    finally:
        consumer.close()
    
    return latest_data

def get_alerts_summary():
    """Récupérer un résumé des alertes depuis HDFS et Kafka"""
    alerts_count = {
        "wind_level_1": 0,
        "wind_level_2": 0,
        "heat_level_1": 0,
        "heat_level_2": 0,
        "total": 0
    }
    
    # D'abord, calculer depuis les données Kafka (plus récentes)
    try:
        weather_data = get_latest_weather()
        for data in weather_data:
            wind_level = data.get("wind_alert_level", "level_0")
            heat_level = data.get("heat_alert_level", "level_0")
            
            # Compter seulement les alertes (level_1 ou level_2)
            if wind_level == "level_1":
                alerts_count["wind_level_1"] += 1
                alerts_count["total"] += 1
            elif wind_level == "level_2":
                alerts_count["wind_level_2"] += 1
                alerts_count["total"] += 1
            
            if heat_level == "level_1":
                alerts_count["heat_level_1"] += 1
                if wind_level == "level_0":  # Ne pas compter deux fois
                    alerts_count["total"] += 1
            elif heat_level == "level_2":
                alerts_count["heat_level_2"] += 1
                if wind_level == "level_0":  # Ne pas compter deux fois
                    alerts_count["total"] += 1
    except Exception as e:
        print(f"Erreur calcul alertes Kafka: {e}")
    
    # Ensuite, compléter avec les données HDFS (historiques)
    try:
        countries = HDFS_CLIENT.list(HDFS_BASE_PATH)
        for country in countries:
            country_path = f"{HDFS_BASE_PATH}/{country}"
            try:
                cities = HDFS_CLIENT.list(country_path)
                for city in cities:
                    city_path = f"{country_path}/{city}"
                    try:
                        alert_file = f"{city_path}/alerts.json"
                        if HDFS_CLIENT.status(alert_file, strict=False):
                            with HDFS_CLIENT.read(alert_file) as reader:
                                for line in reader:
                                    if line.strip():
                                        alert = json.loads(line)
                                        alerts_count["total"] += 1
                                        wind_level = alert.get("wind_alert_level", "level_0")
                                        heat_level = alert.get("heat_alert_level", "level_0")
                                        if wind_level == "level_1":
                                            alerts_count["wind_level_1"] += 1
                                        elif wind_level == "level_2":
                                            alerts_count["wind_level_2"] += 1
                                        if heat_level == "level_1":
                                            alerts_count["heat_level_1"] += 1
                                        elif heat_level == "level_2":
                                            alerts_count["heat_level_2"] += 1
                    except:
                        continue
            except:
                continue
    except Exception as e:
        print(f"Erreur HDFS: {e}")
    
    return alerts_count

def get_anomalies():
    """Récupérer les anomalies récentes"""
    consumer = KafkaConsumer(
        "weather_anomalies",
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=2000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )
    
    anomalies = []
    try:
        for msg in consumer:
            anomalies.append(msg.value)
            if len(anomalies) >= 50:  # Lire jusqu'à 50
                break
        # Garder seulement les 20 dernières
        anomalies = anomalies[-20:] if len(anomalies) > 20 else anomalies
    except Exception as e:
        print(f"Erreur lecture anomalies: {e}")
    finally:
        consumer.close()
    
    return anomalies

@app.route('/')
def index():
    """Page d'accueil avec dashboard principal"""
    return render_template('index.html')

@app.route('/api/weather/latest')
def api_latest_weather():
    """API pour les dernières données météo"""
    data = get_latest_weather()
    return jsonify(data)

@app.route('/api/alerts/summary')
def api_alerts_summary():
    """API pour le résumé des alertes"""
    summary = get_alerts_summary()
    return jsonify(summary)

@app.route('/api/anomalies')
def api_anomalies():
    """API pour les anomalies"""
    anomalies = get_anomalies()
    return jsonify(anomalies)

@app.route('/api/stats')
def api_stats():
    """API pour les statistiques globales"""
    alerts = get_alerts_summary()
    latest_weather = get_latest_weather()
    
    stats = {
        "total_alerts": alerts["total"],
        "cities_monitored": len(set(w.get("city") for w in latest_weather if w.get("city"))),
        "last_update": datetime.now().isoformat(),
        "alerts_breakdown": alerts
    }
    
    return jsonify(stats)

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)

