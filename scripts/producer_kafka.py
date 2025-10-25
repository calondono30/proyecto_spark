from kafka import KafkaProducer
import time
import json

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic = "mensajes"

print("Enviando mensajes a Kafka...")
for i in range(10):
    mensaje = {"id": i, "texto": f"Mensaje número {i}"}
    producer.send(topic, mensaje)
    print(f"Enviado: {mensaje}")
    time.sleep(1)

producer.flush()
producer.close()
print("Finalizado envío de mensajes.")