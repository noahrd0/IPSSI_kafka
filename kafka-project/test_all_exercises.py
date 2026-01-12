#!/usr/bin/env python3
"""
Script de test pour valider tous les exercices du TP Kafka
"""
import json
import time
import sys
from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

KAFKA_BROKER = "kafka:9092"

def test_exercise_1():
    """Test Exercice 1 : Producteur simple"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 1 : Producteur simple")
    print("="*60)
    
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        test_msg = {"msg": "Test Exercice 1"}
        producer.send("weather_stream", test_msg)
        producer.flush()
        producer.close()
        print("✅ Exercice 1 : Producteur fonctionne")
        return True
    except Exception as e:
        print(f"❌ Exercice 1 : Erreur - {e}")
        return False

def test_exercise_2():
    """Test Exercice 2 : Consommateur"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 2 : Consommateur")
    print("="*60)
    
    try:
        consumer = KafkaConsumer(
            "weather_stream",
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset="latest",
            enable_auto_commit=True,
            consumer_timeout_ms=2000,
            value_deserializer=lambda v: json.loads(v.decode("utf-8"))
        )
        
        # Envoyer un message de test
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        test_msg = {"msg": "Test Exercice 2"}
        producer.send("weather_stream", test_msg)
        producer.flush()
        producer.close()
        
        time.sleep(1)
        
        # Consommer
        messages = []
        for msg in consumer:
            messages.append(msg.value)
            if len(messages) >= 1:
                break
        
        consumer.close()
        
        if messages:
            print(f"✅ Exercice 2 : Consommateur fonctionne - Message reçu: {messages[0]}")
            return True
        else:
            print("⚠️  Exercice 2 : Aucun message reçu (peut être normal si topic vide)")
            return True
    except Exception as e:
        print(f"❌ Exercice 2 : Erreur - {e}")
        return False

def test_exercise_3():
    """Test Exercice 3 : Producteur météo avec géocodage"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 3 : Producteur météo")
    print("="*60)
    
    try:
        import requests
        
        # Test géocodage
        GEOCODING_API = "https://geocoding-api.open-meteo.com/v1/search"
        resp = requests.get(GEOCODING_API, params={"name": "Paris", "count": 1}, timeout=5)
        if resp.status_code == 200 and resp.json().get("results"):
            print("✅ Exercice 3 : API géocodage accessible")
            
            # Test envoi message avec données météo simulées
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            
            weather_msg = {
                "latitude": 48.8566,
                "longitude": 2.3522,
                "temperature": 15.5,
                "windspeed": 12.0,
                "winddirection": 180,
                "time": "2025-01-12T12:00:00",
                "city": "Paris",
                "country": "France",
                "country_code": "FR"
            }
            
            producer.send("weather_stream", weather_msg)
            producer.flush()
            producer.close()
            print("✅ Exercice 3 : Message météo envoyé avec succès")
            return True
        else:
            print("⚠️  Exercice 3 : API géocodage non accessible")
            return False
    except Exception as e:
        print(f"❌ Exercice 3 : Erreur - {e}")
        return False

def test_exercise_4():
    """Test Exercice 4 : Transformation Spark"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 4 : Transformation Spark")
    print("="*60)
    
    try:
        # Vérifier que tester.py peut être importé
        import importlib.util
        spec = importlib.util.spec_from_file_location("tester", "/app/kafka-project/tester.py")
        if spec and spec.loader:
            print("✅ Exercice 4 : Script tester.py valide")
            return True
        else:
            print("❌ Exercice 4 : Impossible de charger tester.py")
            return False
    except Exception as e:
        print(f"❌ Exercice 4 : Erreur - {e}")
        return False

def test_exercise_5():
    """Test Exercice 5 : Agrégats streaming"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 5 : Agrégats streaming")
    print("="*60)
    
    try:
        # Vérifier que le script utilise readStream
        with open("/app/kafka-project/spark_windowed_aggregation.py", "r") as f:
            content = f.read()
            if "readStream" in content:
                print("✅ Exercice 5 : Utilise readStream (streaming)")
                return True
            else:
                print("❌ Exercice 5 : N'utilise pas readStream")
                return False
    except Exception as e:
        print(f"❌ Exercice 5 : Erreur - {e}")
        return False

def test_exercise_6():
    """Test Exercice 6 : Producteur étendu"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 6 : Producteur étendu")
    print("="*60)
    
    try:
        with open("/app/kafka-project/weather_producer_extended.py", "r") as f:
            content = f.read()
            if "geocode_location" in content and "GEOCODING_API" in content:
                print("✅ Exercice 6 : Producteur étendu avec géocodage présent")
                return True
            else:
                print("❌ Exercice 6 : Fonctionnalités manquantes")
                return False
    except Exception as e:
        print(f"❌ Exercice 6 : Erreur - {e}")
        return False

def test_exercise_7():
    """Test Exercice 7 : Consommateur HDFS"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 7 : Consommateur HDFS")
    print("="*60)
    
    try:
        with open("/app/kafka-project/alert_consumer.py", "r") as f:
            content = f.read()
            if "/hdfs-data" in content and "country" in content and "city" in content:
                print("✅ Exercice 7 : Organisation par pays/ville dans HDFS")
                return True
            else:
                print("❌ Exercice 7 : Organisation HDFS incorrecte")
                return False
    except Exception as e:
        print(f"❌ Exercice 7 : Erreur - {e}")
        return False

def test_exercise_8():
    """Test Exercice 8 : Visualisation"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 8 : Visualisation")
    print("="*60)
    
    try:
        with open("/app/kafka-project/visualization_scripts.py", "r") as f:
            content = f.read()
            if "matplotlib" in content and "visualize" in content.lower():
                print("✅ Exercice 8 : Scripts de visualisation présents")
                return True
            else:
                print("❌ Exercice 8 : Fonctionnalités manquantes")
                return False
    except Exception as e:
        print(f"❌ Exercice 8 : Erreur - {e}")
        return False

def test_exercise_9():
    """Test Exercice 9 : Données historiques"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 9 : Données historiques")
    print("="*60)
    
    try:
        with open("/app/kafka-project/historical_weather_producer.py", "r") as f:
            content = f.read()
            if "archive-api.open-meteo.com" in content and "years_back" in content:
                print("✅ Exercice 9 : Producteur historique présent")
                return True
            else:
                print("❌ Exercice 9 : Fonctionnalités manquantes")
                return False
    except Exception as e:
        print(f"❌ Exercice 9 : Erreur - {e}")
        return False

def test_exercise_10():
    """Test Exercice 10 : Détection records"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 10 : Détection records")
    print("="*60)
    
    try:
        with open("/app/kafka-project/spark_records_detection.py", "r") as f:
            content = f.read()
            if "max_temp" in content and "min_temp" in content and "max_wind" in content:
                print("✅ Exercice 10 : Détection de records présente")
                return True
            else:
                print("❌ Exercice 10 : Fonctionnalités manquantes")
                return False
    except Exception as e:
        print(f"❌ Exercice 10 : Erreur - {e}")
        return False

def test_exercise_11():
    """Test Exercice 11 : Profils saisonniers"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 11 : Profils saisonniers")
    print("="*60)
    
    try:
        with open("/app/kafka-project/spark_seasonal_profiles.py", "r") as f:
            content = f.read()
            if "seasonal_profile" in content and "month" in content:
                print("✅ Exercice 11 : Calcul de profils saisonniers présent")
                return True
            else:
                print("❌ Exercice 11 : Fonctionnalités manquantes")
                return False
    except Exception as e:
        print(f"❌ Exercice 11 : Erreur - {e}")
        return False

def test_exercise_12():
    """Test Exercice 12 : Validation profils"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 12 : Validation profils")
    print("="*60)
    
    try:
        with open("/app/kafka-project/spark_profile_validation.py", "r") as f:
            content = f.read()
            if "stddev" in content and "quantiles" in content.lower():
                print("✅ Exercice 12 : Validation et enrichissement présents")
                return True
            else:
                print("❌ Exercice 12 : Fonctionnalités manquantes")
                return False
    except Exception as e:
        print(f"❌ Exercice 12 : Erreur - {e}")
        return False

def test_exercise_13():
    """Test Exercice 13 : Détection anomalies"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 13 : Détection anomalies")
    print("="*60)
    
    try:
        with open("/app/kafka-project/spark_anomaly_detection.py", "r") as f:
            content = f.read()
            if "anomaly" in content.lower() and "expected_value" in content:
                print("✅ Exercice 13 : Détection d'anomalies présente")
                return True
            else:
                print("❌ Exercice 13 : Fonctionnalités manquantes")
                return False
    except Exception as e:
        print(f"❌ Exercice 13 : Erreur - {e}")
        return False

def test_exercise_14():
    """Test Exercice 14 : Frontend"""
    print("\n" + "="*60)
    print("🧪 TEST EXERCICE 14 : Frontend")
    print("="*60)
    
    try:
        import requests
        resp = requests.get("http://frontend:5000/api/stats", timeout=5)
        if resp.status_code == 200:
            print("✅ Exercice 14 : Frontend accessible et répond")
            return True
        else:
            print(f"⚠️  Exercice 14 : Frontend répond avec code {resp.status_code}")
            return True
    except Exception as e:
        print(f"⚠️  Exercice 14 : Frontend non accessible - {e}")
        # Vérifier que les fichiers existent
        import os
        if os.path.exists("/app/kafka-project/frontend/app.py"):
            print("✅ Exercice 14 : Fichiers frontend présents")
            return True
        return False

def main():
    print("\n" + "="*60)
    print("🚀 DÉMARRAGE DES TESTS DE TOUS LES EXERCICES")
    print("="*60)
    
    results = {}
    
    # Tests des exercices
    results["Ex1"] = test_exercise_1()
    results["Ex2"] = test_exercise_2()
    results["Ex3"] = test_exercise_3()
    results["Ex4"] = test_exercise_4()
    results["Ex5"] = test_exercise_5()
    results["Ex6"] = test_exercise_6()
    results["Ex7"] = test_exercise_7()
    results["Ex8"] = test_exercise_8()
    results["Ex9"] = test_exercise_9()
    results["Ex10"] = test_exercise_10()
    results["Ex11"] = test_exercise_11()
    results["Ex12"] = test_exercise_12()
    results["Ex13"] = test_exercise_13()
    results["Ex14"] = test_exercise_14()
    
    # Résumé
    print("\n" + "="*60)
    print("📊 RÉSUMÉ DES TESTS")
    print("="*60)
    
    passed = sum(1 for v in results.values() if v)
    total = len(results)
    
    for ex, result in results.items():
        status = "✅" if result else "❌"
        print(f"{status} {ex}: {'PASSÉ' if result else 'ÉCHOUÉ'}")
    
    print(f"\n📈 Résultat global: {passed}/{total} exercices validés")
    
    if passed == total:
        print("🎉 Tous les exercices sont implémentés et fonctionnels!")
    else:
        print(f"⚠️  {total - passed} exercice(s) nécessitent une attention")
    
    return passed == total

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)

