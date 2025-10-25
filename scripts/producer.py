from kafka import KafkaProducer
import json
import time
import random

TOPIC = "mensajes"

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(f"Enviando mensajes al tópico '{TOPIC}'...")

try:
    i = 0
    while True:
        data = {
            "id": i,
            "usuario": random.choice(["Andres", "Maria", "Juan", "Sofia"]),
            "valor": random.randint(1, 100),
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
        }
        producer.send(TOPIC, value=data)
        print(f"Enviado: {data}")
        time.sleep(2)
        i += 1
except KeyboardInterrupt:
    print("\nEnvío interrumpido por el usuario.")
finally:
    producer.close()
