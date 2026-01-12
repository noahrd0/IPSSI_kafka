# TP Kafka - Guide d'utilisation

Ce projet contient tous les exercices du TP Kafka implémentés et prêts à être utilisés.

## 🚀 Démarrage rapide

1. **Démarrer l'environnement Docker** :
```bash
docker compose up -d
```

2. **Accéder au conteneur Python** :
```bash
docker exec -it python-app bash
cd kafka-project
```

## 📋 Liste des exercices

### Exercice 1 : Producteur simple
```bash
python producer_test.py
```

### Exercice 2 : Consommateur simple
```bash
python consumer_test.py weather_stream
# ou pour un autre topic :
python consumer_test.py weather_transformed
```

### Exercice 3 : Producteur de données météo
```bash
python weather_producer.py Paris France
# ou
python weather_producer.py Berlin
```

### Exercice 4 : Transformation Spark avec alertes
```bash
python tester.py
```
Ce script lit depuis `weather_stream`, applique les règles d'alertes et écrit dans `weather_transformed`.

### Exercice 5 : Agrégats en temps réel
```bash
python spark_windowed_aggregation.py
```
Calcule des agrégats sur des fenêtres de 1 minute.

### Exercice 6 : Producteur étendu avec géocodage
```bash
python weather_producer_extended.py Paris France
```

### Exercice 7 : Consommateur d'alertes avec HDFS
```bash
python alert_consumer.py
```
Stocke les alertes dans HDFS organisées par pays/ville : `/hdfs-data/{country}/{city}/alerts.json`

### Exercice 8 : Visualisation et agrégation
```bash
python visualization_scripts.py
```
Génère des graphiques et un rapport récapitulatif.

### Exercice 9 : Données historiques (10 ans)
```bash
python historical_weather_producer.py Paris France 10
```
Récupère 10 ans de données et les envoie dans le topic `weather_history_raw`.

### Exercice 10 : Détection de records climatiques
```bash
python spark_records_detection.py
```
Détecte les records (jour le plus chaud/froid, rafale max, période pluvieuse) et les envoie dans `weather_records`.

### Exercice 11 : Profils saisonniers
```bash
python spark_seasonal_profiles.py
```
Calcule les profils saisonniers par ville et les sauvegarde dans HDFS.

### Exercice 12 : Validation et enrichissement des profils
```bash
python spark_profile_validation.py
```
Valide et enrichit les profils saisonniers avec statistiques (écart-type, quantiles, médiane).

### Exercice 13 : Détection d'anomalies
```bash
python spark_anomaly_detection.py
```
Détecte les anomalies en comparant les données temps réel avec les profils historiques.

### Exercice 14 : Frontend web
```bash
# Dans le conteneur frontend (démarre automatiquement avec docker-compose)
# Ou manuellement :
cd frontend
python app.py
```
Accéder à l'interface web : http://localhost:5000

## 🔄 Workflow complet recommandé

1. **Démarrer les services** :
```bash
docker compose up -d
```

2. **Produire des données temps réel** (terminal 1) :
```bash
docker exec -it python-app bash
cd kafka-project
python weather_producer_extended.py Paris France
```

3. **Transformer les données** (terminal 2) :
```bash
docker exec -it python-app bash
cd kafka-project
python tester.py
```

4. **Consommer les alertes** (terminal 3) :
```bash
docker exec -it python-app bash
cd kafka-project
python alert_consumer.py
```

5. **Visualiser les agrégats** (terminal 4) :
```bash
docker exec -it python-app bash
cd kafka-project
python spark_windowed_aggregation.py
```

6. **Accéder au frontend** :
Ouvrir http://localhost:5000 dans un navigateur

## 📁 Structure HDFS

Les données sont organisées dans HDFS comme suit :
```
/hdfs-data/
  {country}/
    {city}/
      alerts.json                    # Alertes temps réel
      weather_history_raw/           # Données historiques brutes
      seasonal_profile/              # Profils saisonniers
      seasonal_profile_enriched/    # Profils enrichis
      weather_records/               # Records climatiques
      anomalies/                     # Anomalies détectées
```

## 🔍 Vérification des topics Kafka

Pour lister les topics :
```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Pour voir les messages d'un topic :
```bash
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic weather_stream --from-beginning
```

## 📊 Topics Kafka utilisés

- `weather_stream` : Données météo brutes
- `weather_current` : Données météo actuelles (legacy)
- `weather_transformed` : Données transformées avec alertes
- `weather_history_raw` : Données historiques (10 ans)
- `weather_records` : Records climatiques détectés
- `weather_anomalies` : Anomalies détectées

## 🛠️ Dépannage

Si un service ne démarre pas :
```bash
docker compose logs <service_name>
```

Pour redémarrer un service :
```bash
docker compose restart <service_name>
```

Pour tout redémarrer :
```bash
docker compose down
docker compose up -d
```

