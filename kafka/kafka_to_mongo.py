from kafka import KafkaConsumer
from pymongo import MongoClient
import json

# Configuración
KAFKA_BOOTSTRAP = "127.0.0.1:29092"
TOPIC = "test-conn"
MONGO_URI = "mongodb://127.0.0.1:27017"
DB_NAME = "demo_db"
COLLECTION_NAME = "messages"

def main():
    # Conexión a MongoDB
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    collection = db[COLLECTION_NAME]

    # Conexión a Kafka
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    print(f"Escuchando mensajes del topic '{TOPIC}' y guardando en MongoDB '{DB_NAME}.{COLLECTION_NAME}'...")

    for message in consumer:
        data = message.value
        print("Mensaje recibido:", data)
        collection.insert_one(data)
        print("Guardado en MongoDB.")

if __name__ == "__main__":
    main()
