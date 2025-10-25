from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'mensajes',
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("Escuchando mensajes de Kafka...")
for msg in consumer:
    print(f"Mensaje recibido: {msg.value}")