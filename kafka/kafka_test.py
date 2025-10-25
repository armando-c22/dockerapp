from kafka import KafkaProducer, KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import json
import time

# Configuración
BOOT = "127.0.0.1:29092"  # Puerto externo para tu broker
TOPIC = "test-conn"

def create_topic():
    admin = KafkaAdminClient(bootstrap_servers=BOOT)
    try:
        topic = NewTopic(name=TOPIC, num_partitions=1, replication_factor=1)
        admin.create_topics([topic])
        print(f"Topic '{TOPIC}' creado.")
    except TopicAlreadyExistsError:
        print(f"Topic '{TOPIC}' ya existe.")
    finally:
        admin.close()

def produce_message():
    producer = KafkaProducer(
        bootstrap_servers=BOOT,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    message = {"pedido": "Pedido 1"}
    producer.send(TOPIC, message)
    producer.flush()
    print(f"Mensaje enviado: {message}")
    producer.close()

def consume_messages():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOT,
        auto_offset_reset="earliest",
        consumer_timeout_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )
    print("Leyendo mensajes del topic...")
    for msg in consumer:
        print(f"Mensaje recibido: {msg.value}")
    consumer.close()

if __name__ == "__main__":
    create_topic()
    time.sleep(2)  # Esperar un poco a que Kafka asigne líder al topic
    produce_message()
    time.sleep(1)  # Esperar a que el mensaje se propague
    consume_messages()
