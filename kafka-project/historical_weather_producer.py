import requests
import json
import sys
import time
from kafka import KafkaProducer
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta

GEOCODING_API = "https://geocoding-api.open-meteo.com/v1/search"
ARCHIVE_API = "https://archive-api.open-meteo.com/v1/archive"

def geocode_location(city, country=None):
    """Obtenir les coordonnées GPS d'une ville"""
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

def fetch_historical_weather(lat, lon, start_date, end_date):
    """Récupérer les données météo historiques pour une période"""
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": start_date.strftime("%Y-%m-%d"),
        "end_date": end_date.strftime("%Y-%m-%d"),
        "daily": "temperature_2m_max,temperature_2m_min,windspeed_10m_max,precipitation_sum",
        "timezone": "auto"
    }
    
    resp = requests.get(ARCHIVE_API, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()

def main():
    if len(sys.argv) < 2:
        print("Usage: python historical_weather_producer.py <city> [country] [years_back]")
        print("Example: python historical_weather_producer.py Paris France 10")
        sys.exit(1)
    
    city = sys.argv[1]
    country = sys.argv[2] if len(sys.argv) > 2 else None
    years_back = int(sys.argv[3]) if len(sys.argv) > 3 else 10
    
    # Géocoder
    print(f"Géocodage de {city}...")
    try:
        location = geocode_location(city, country)
        print(f"✅ {location['city']}, {location['country']} - "
              f"({location['latitude']}, {location['longitude']})")
    except Exception as e:
        print(f"❌ Erreur: {e}")
        sys.exit(1)
    
    # Calculer les dates (10 ans en arrière)
    end_date = datetime.now() - timedelta(days=1)  # Jusqu'à hier
    start_date = end_date - relativedelta(years=years_back)
    
    print(f"\n📅 Récupération des données de {start_date.date()} à {end_date.date()}")
    print("   (Les données sont récupérées par tranches de 1 an pour éviter les limites API)\n")
    
    producer = KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    
    total_records = 0
    
    # Récupérer par années pour éviter les limites
    current_start = start_date
    while current_start < end_date:
        current_end = min(current_start + relativedelta(years=1), end_date)
        
        print(f"📊 Récupération {current_start.date()} -> {current_end.date()}...")
        
        try:
            data = fetch_historical_weather(
                location["latitude"],
                location["longitude"],
                current_start,
                current_end
            )
            
            daily = data.get("daily", {})
            dates = daily.get("time", [])
            temps_max = daily.get("temperature_2m_max", [])
            temps_min = daily.get("temperature_2m_min", [])
            wind_max = daily.get("windspeed_10m_max", [])
            precipitation = daily.get("precipitation_sum", [])
            
            # Envoyer chaque jour dans Kafka
            for i, date_str in enumerate(dates):
                record = {
                    "date": date_str,
                    "latitude": location["latitude"],
                    "longitude": location["longitude"],
                    "city": location["city"],
                    "country": location["country"],
                    "country_code": location["country_code"],
                    "temperature_max": temps_max[i] if i < len(temps_max) else None,
                    "temperature_min": temps_min[i] if i < len(temps_min) else None,
                    "windspeed_max": wind_max[i] if i < len(wind_max) else None,
                    "precipitation": precipitation[i] if i < len(precipitation) else None,
                    "data_type": "historical"
                }
                
                producer.send("weather_history_raw", record)
                total_records += 1
                
                if total_records % 100 == 0:
                    print(f"   ✅ {total_records} enregistrements envoyés...")
            
            print(f"   ✅ {len(dates)} jours récupérés pour cette période")
            
        except Exception as e:
            print(f"   ⚠️  Erreur pour cette période: {e}")
        
        current_start = current_end + timedelta(days=1)
        time.sleep(1)  # Pause entre les requêtes
    
    producer.flush()
    producer.close()
    
    print(f"\n✅ Terminé! {total_records} enregistrements historiques envoyés dans Kafka")
    print(f"   Topic: weather_history_raw")

if __name__ == "__main__":
    main()

