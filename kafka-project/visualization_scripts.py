from hdfs import InsecureClient
import json
import matplotlib.pyplot as plt
import pandas as pd
from collections import defaultdict
import os

def load_alerts_from_hdfs():
    """Charger les alertes depuis HDFS"""
    hdfs_client = InsecureClient("http://namenode:9870", user="root")
    hdfs_base_path = "/hdfs-data"
    
    alerts_data = []
    
    try:
        countries = hdfs_client.list(hdfs_base_path)
        for country in countries:
            country_path = f"{hdfs_base_path}/{country}"
            try:
                cities = hdfs_client.list(country_path)
                for city in cities:
                    city_path = f"{country_path}/{city}"
                    try:
                        alert_file = f"{city_path}/alerts.json"
                        if hdfs_client.status(alert_file, strict=False):
                            with hdfs_client.read(alert_file) as reader:
                                for line in reader:
                                    if line.strip():
                                        alert = json.loads(line)
                                        alerts_data.append(alert)
                    except:
                        continue
            except:
                continue
    except Exception as e:
        print(f"⚠️  Erreur lecture HDFS: {e}")
    
    return alerts_data

def visualize_temperature_evolution(alerts_data):
    """Visualiser l'évolution de la température"""
    if not alerts_data:
        print("❌ Aucune donnée disponible")
        return
    
    df = pd.DataFrame(alerts_data)
    df['time'] = pd.to_datetime(df.get('time', df.get('event_time')))
    df = df.sort_values('time')
    
    plt.figure(figsize=(12, 6))
    plt.plot(df['time'], df['temperature'], marker='o', markersize=3)
    plt.title('Évolution de la température au fil du temps')
    plt.xlabel('Temps')
    plt.ylabel('Température (°C)')
    plt.xticks(rotation=45)
    plt.grid(True)
    plt.tight_layout()
    plt.savefig('/tmp/temperature_evolution.png')
    print("✅ Graphique sauvegardé: /tmp/temperature_evolution.png")

def visualize_windspeed_evolution(alerts_data):
    """Visualiser l'évolution de la vitesse du vent"""
    if not alerts_data:
        return
    
    df = pd.DataFrame(alerts_data)
    df['time'] = pd.to_datetime(df.get('time', df.get('event_time')))
    df = df.sort_values('time')
    
    plt.figure(figsize=(12, 6))
    plt.plot(df['time'], df['windspeed'], marker='o', markersize=3, color='orange')
    plt.title('Évolution de la vitesse du vent au fil du temps')
    plt.xlabel('Temps')
    plt.ylabel('Vitesse du vent (km/h)')
    plt.xticks(rotation=45)
    plt.grid(True)
    plt.tight_layout()
    plt.savefig('/tmp/windspeed_evolution.png')
    print("✅ Graphique sauvegardé: /tmp/windspeed_evolution.png")

def visualize_alert_counts(alerts_data):
    """Visualiser le nombre d'alertes par niveau"""
    if not alerts_data:
        return
    
    wind_alerts = defaultdict(int)
    heat_alerts = defaultdict(int)
    
    for alert in alerts_data:
        wind_level = alert.get('wind_alert_level', 'level_0')
        heat_level = alert.get('heat_alert_level', 'level_0')
        
        if wind_level in ['level_1', 'level_2']:
            wind_alerts[wind_level] += 1
        if heat_level in ['level_1', 'level_2']:
            heat_alerts[heat_level] += 1
    
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 6))
    
    # Alertes vent
    if wind_alerts:
        ax1.bar(wind_alerts.keys(), wind_alerts.values(), color='blue')
        ax1.set_title('Nombre d\'alertes vent par niveau')
        ax1.set_ylabel('Nombre d\'alertes')
    
    # Alertes chaleur
    if heat_alerts:
        ax2.bar(heat_alerts.keys(), heat_alerts.values(), color='red')
        ax2.set_title('Nombre d\'alertes chaleur par niveau')
        ax2.set_ylabel('Nombre d\'alertes')
    
    plt.tight_layout()
    plt.savefig('/tmp/alert_counts.png')
    print("✅ Graphique sauvegardé: /tmp/alert_counts.png")

def visualize_weather_code_by_country(alerts_data):
    """Visualiser le code météo le plus fréquent par pays"""
    if not alerts_data:
        return
    
    df = pd.DataFrame(alerts_data)
    
    if 'weathercode' not in df.columns and 'country' not in df.columns:
        print("⚠️  Colonnes manquantes pour cette visualisation")
        return
    
    weather_by_country = df.groupby(['country', 'weathercode']).size().reset_index(name='count')
    most_frequent = weather_by_country.loc[weather_by_country.groupby('country')['count'].idxmax()]
    
    plt.figure(figsize=(12, 6))
    plt.bar(range(len(most_frequent)), most_frequent['count'])
    plt.xticks(range(len(most_frequent)), most_frequent['country'], rotation=45)
    plt.title('Code météo le plus fréquent par pays')
    plt.ylabel('Fréquence')
    plt.xlabel('Pays')
    plt.tight_layout()
    plt.savefig('/tmp/weather_code_by_country.png')
    print("✅ Graphique sauvegardé: /tmp/weather_code_by_country.png")

def generate_summary_report(alerts_data):
    """Générer un rapport récapitulatif"""
    if not alerts_data:
        print("❌ Aucune donnée disponible")
        return
    
    df = pd.DataFrame(alerts_data)
    
    report = {
        "total_alerts": len(alerts_data),
        "cities": df['city'].nunique() if 'city' in df.columns else 0,
        "countries": df['country'].nunique() if 'country' in df.columns else 0,
        "avg_temperature": df['temperature'].mean() if 'temperature' in df.columns else None,
        "avg_windspeed": df['windspeed'].mean() if 'windspeed' in df.columns else None,
        "wind_alerts_level_1": len(df[df.get('wind_alert_level') == 'level_1']) if 'wind_alert_level' in df.columns else 0,
        "wind_alerts_level_2": len(df[df.get('wind_alert_level') == 'level_2']) if 'wind_alert_level' in df.columns else 0,
        "heat_alerts_level_1": len(df[df.get('heat_alert_level') == 'level_1']) if 'heat_alert_level' in df.columns else 0,
        "heat_alerts_level_2": len(df[df.get('heat_alert_level') == 'level_2']) if 'heat_alert_level' in df.columns else 0,
    }
    
    print("\n📊 RAPPORT RÉCAPITULATIF")
    print("=" * 50)
    for key, value in report.items():
        print(f"{key}: {value}")
    print("=" * 50)
    
    # Sauvegarder le rapport
    with open('/tmp/summary_report.json', 'w') as f:
        json.dump(report, f, indent=2)
    print("\n✅ Rapport sauvegardé: /tmp/summary_report.json")

def main():
    print("📂 Chargement des données depuis HDFS...")
    alerts_data = load_alerts_from_hdfs()
    
    if not alerts_data:
        print("❌ Aucune donnée trouvée dans HDFS")
        print("   Assurez-vous que alert_consumer.py a été exécuté")
        return
    
    print(f"✅ {len(alerts_data)} alertes chargées\n")
    
    # Générer les visualisations
    print("📊 Génération des visualisations...")
    visualize_temperature_evolution(alerts_data)
    visualize_windspeed_evolution(alerts_data)
    visualize_alert_counts(alerts_data)
    visualize_weather_code_by_country(alerts_data)
    
    # Générer le rapport
    generate_summary_report(alerts_data)
    
    print("\n✅ Toutes les visualisations ont été générées!")

if __name__ == "__main__":
    main()

