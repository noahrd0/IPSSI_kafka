import requests
import json
import time
import sys
from kafka import KafkaProducer
from datetime import datetime

GEOCODING_API = "https://geocoding-api.open-meteo.com/v1/search"
WEATHER_API = "https://api.open-meteo.com/v1/forecast"

def geocode_location(city, country=None):
    """Obtenir les coordonnées GPS d'une ville via l'API de géocodage"""
    params = {"name": city, "count": 1}
    if country:
        params["name"] = f"{city},{country}"
    
    resp = requests.get(GEOCODING_API, params=params, timeout=10)
    resp.raise_for_status()
    results = resp.json().get("results", [])
    
    if not results:
        raise ValueError(f"Ville non trouvée: {city}")
    
    location = results[0]
    return {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "city": location.get("name", city),
        "country": location.get("country", country or "Unknown"),
        "country_code": location.get("country_code", ""),
        "admin1": location.get("admin1", ""),  # État/Région
        "timezone": location.get("timezone", "")
    }

def fetch_weather(lat, lon):
    """Récupérer les données météo actuelles avec plus de détails"""
    params = {
        "latitude": lat,
        "longitude": lon,
        "current_weather": "true",
        "hourly": "temperature_2m,windspeed_10m,winddirection_10m",
        "timezone": "auto"
    }
    resp = requests.get(WEATHER_API, params=params, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    
    current = data.get("current_weather", {})
    hourly = data.get("hourly", {})
    
    return {
        **current,
        "hourly_temp": hourly.get("temperature_2m", [])[:24] if hourly else [],
        "hourly_wind": hourly.get("windspeed_10m", [])[:24] if hourly else []
    }

def main():
    # Accepter ville et pays en arguments
    if len(sys.argv) < 2:
        print("Usage: python weather_producer_extended.py <city> [country]")
        print("Example: python weather_producer_extended.py Paris France")
        sys.exit(1)
    
    city = sys.argv[1]
    country = sys.argv[2] if len(sys.argv) > 2 else None
    
    # Géocoder la ville
    print(f"Géocodage de {city}...")
    try:
        location = geocode_location(city, country)
        print(f"✅ Coordonnées trouvées: {location['latitude']}, {location['longitude']}")
        print(f"   Ville: {location['city']}, Pays: {location['country']}")
        print(f"   Timezone: {location.get('timezone', 'N/A')}")
    except Exception as e:
        print(f"❌ Erreur de géocodage: {e}")
        sys.exit(1)
    
    producer = KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    
    print(f"\n🚀 Démarrage de la production de données météo pour {location['city']}, {location['country']}")
    print("   Appuyez sur Ctrl+C pour arrêter\n")
    
    try:
        while True:
            weather = fetch_weather(location["latitude"], location["longitude"])
            if weather:
                # Enrichir avec les informations de localisation et métadonnées
                weather["latitude"] = location["latitude"]
                weather["longitude"] = location["longitude"]
                weather["city"] = location["city"]
                weather["country"] = location["country"]
                weather["country_code"] = location["country_code"]
                weather["admin1"] = location.get("admin1", "")
                weather["timezone"] = location.get("timezone", "")
                weather["producer_timestamp"] = datetime.utcnow().isoformat() + "Z"
                
                producer.send("weather_stream", weather)
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Données envoyées - "
                      f"Temp: {weather.get('temperature', 'N/A')}°C, "
                      f"Vent: {weather.get('windspeed', 'N/A')} km/h")
            time.sleep(60)  # poll once per minute
    except KeyboardInterrupt:
        print("\n\n⏹️  Arrêt du producteur...")
        producer.flush()
        producer.close()
        print("✅ Producteur arrêté proprement")

if __name__ == "__main__":
    main()

