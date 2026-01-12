#!/bin/bash
# Script pour démarrer tous les composants du pipeline Kafka

echo "🚀 Démarrage du pipeline Kafka complet..."

# Fonction pour envoyer des données de test directement transformées
send_test_data() {
    echo "📤 Envoi de données de test transformées..."
    python3 << 'EOF'
from kafka import KafkaProducer
import json
from datetime import datetime
import time

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Envoyer plusieurs messages transformés avec alertes
cities = [
    {"city": "Paris", "country": "France", "temp": 28.5, "wind": 15.0},
    {"city": "Lyon", "country": "France", "temp": 22.0, "wind": 8.0},
    {"city": "Marseille", "country": "France", "temp": 30.0, "wind": 18.0},
    {"city": "Berlin", "country": "Germany", "temp": 20.0, "wind": 12.0},
    {"city": "Madrid", "country": "Spain", "temp": 32.0, "wind": 10.0},
]

for i, city_data in enumerate(cities):
    # Déterminer les niveaux d'alerte
    wind_level = "level_0"
    if city_data["wind"] >= 20:
        wind_level = "level_2"
    elif city_data["wind"] >= 10:
        wind_level = "level_1"
    
    heat_level = "level_0"
    if city_data["temp"] >= 35:
        heat_level = "level_2"
    elif city_data["temp"] >= 25:
        heat_level = "level_1"
    
    msg = {
        "event_time": datetime.now().isoformat(),
        "latitude": 48.8566 + i,
        "longitude": 2.3522 + i,
        "temperature": city_data["temp"],
        "windspeed": city_data["wind"],
        "winddirection": 180,
        "wind_alert_level": wind_level,
        "heat_alert_level": heat_level,
        "city": city_data["city"],
        "country": city_data["country"],
        "country_code": "FR" if city_data["country"] == "France" else "DE" if city_data["country"] == "Germany" else "ES",
        "time": datetime.now().isoformat()
    }
    
    producer.send("weather_transformed", msg)
    print(f"✅ Envoyé: {city_data['city']} - Temp: {city_data['temp']}°C, Vent: {city_data['wind']} km/h")
    time.sleep(0.5)

producer.flush()
producer.close()
print("\n✅ Toutes les données de test ont été envoyées!")
EOF
}

# Envoyer les données
send_test_data

echo ""
echo "✅ Pipeline démarré!"
echo "📊 Accédez au frontend: http://localhost:5000"
echo ""
echo "💡 Pour démarrer les producteurs en continu:"
echo "   Terminal 1: python weather_producer_extended.py Paris France"
echo "   Terminal 2: python tester.py"
echo "   Terminal 3: python alert_consumer.py"

