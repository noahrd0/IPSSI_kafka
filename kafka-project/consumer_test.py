from kafka import KafkaConsumer
import json
import sys

def main():
    # Accepter le topic en argument, défaut: weather_stream
    topic = sys.argv[1] if len(sys.argv) > 1 else "weather_stream"
    
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers="kafka:9092",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )
    print(f"Consumer started, listening to topic: {topic}")
    for msg in consumer:
        print("Received:", msg.value)

if __name__ == "__main__":
    main()
