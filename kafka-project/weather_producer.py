import requests
import json
import time
import sys
from kafka import KafkaProducer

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
        "country_code": location.get("country_code", "")
    }

def fetch_weather(lat, lon):
    """Récupérer les données météo actuelles"""
    params = {
        "latitude": lat,
        "longitude": lon,
        "current_weather": "true"
    }
    resp = requests.get(WEATHER_API, params=params, timeout=10)
    resp.raise_for_status()
    return resp.json().get("current_weather", {})

def main():
    # Accepter ville et pays en arguments
    if len(sys.argv) < 2:
        print("Usage: python weather_producer.py <city> [country]")
        print("Example: python weather_producer.py Paris France")
        sys.exit(1)
    
    city = sys.argv[1]
    country = sys.argv[2] if len(sys.argv) > 2 else None
    
    # Géocoder la ville
    print(f"Géocodage de {city}...")
    location = geocode_location(city, country)
    print(f"Coordonnées trouvées: {location['latitude']}, {location['longitude']}")
    print(f"Ville: {location['city']}, Pays: {location['country']}")
    
    producer = KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    
    while True:
        weather = fetch_weather(location["latitude"], location["longitude"])
        if weather:
            # Ajouter les informations de localisation
            weather["latitude"] = location["latitude"]
            weather["longitude"] = location["longitude"]
            weather["city"] = location["city"]
            weather["country"] = location["country"]
            weather["country_code"] = location["country_code"]
            
            producer.send("weather_stream", weather)
            print("Sent:", weather)
        time.sleep(60)  # poll once per minute

if __name__ == "__main__":
    main()
