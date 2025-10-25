# Proyecto Spark + Kafka Streaming

Este proyecto implementa un flujo de procesamiento de datos en tiempo real utilizando **Apache Kafka** y **Apache Spark Streaming**.

## Estructura

proyecto_spark/
│
├── scripts/
│   ├── batch_processing.py
│   ├── producer.py
│   ├── prueba_spark.py
│   ├── streaming_kafka_spark.py
│   └── streaming_processing.py
│
├── data/
│   └── mensajes.txt
│
├── logs/
│   └── spark.log
│
├── output/                # (se genera automáticamente)
│
├── checkpoints/           # (se genera automáticamente)
│
└── requirements.txt


##  Ejecución

### 1. Iniciar Zookeeper y Kafka

cd /opt/Kafka
bin/zookeeper-server-start.sh config/zookeeper.properties &
bin/kafka-server-start.sh config/server.properties &


### 2. Crear el tópico

bin/kafka-topics.sh --create --topic mensajes --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

### 3. Verificar que se haya creado correctamente con:

bin/kafka-topics.sh --list --bootstrap-server localhost:9092

## 4. Ejecutar el productor de mensajes

cd ~/proyecto_spark
python3 scripts/producer.py


## 5. Ejecutar el consumidor (Spark Streaming)

spark-submit --master spark://maquinavirtual:7077 scripts/streaming_kafka_spark.py

## 6. Monitorear la ejecución

Spark Master UI: http://192.168.18.9:8080

## Muestra los workers, apps y jobs activos.

Spark Application UI: http://192.168.18.9:4040

## Permite visualizar los stages, tasks y streaming jobs en ejecución.

## Requisitos

<!-- Apache Kafka

Apache Spark

Python 3.8+

Librerías del archivo requirements.txt

Autor -->

<!-- Carlos Andrés Londoño
Proyecto de integración Spark + Kafka
Universidad Nacional Abierta y a Distancia (UNAD) -->