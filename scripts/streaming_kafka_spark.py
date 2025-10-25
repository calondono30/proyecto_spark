from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, avg
from pyspark.sql.types import StructType, StringType, IntegerType

# Crear sesión Spark
spark = SparkSession.builder \
    .appName("KafkaSparkStreaming") \
    .master("spark://maquinavirtual:7077") \
    .config("spark.streaming.stopGracefullyOnShutdown", "true") \
    .config("spark.sql.streaming.checkpointLocation", "/home/calondono/proyecto_spark/checkpoints") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Definir esquema JSON esperado desde Kafka
schema = StructType() \
    .add("id", IntegerType()) \
    .add("usuario", StringType()) \
    .add("valor", IntegerType()) \
    .add("timestamp", StringType())

# Leer flujo desde Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "mensajes") \
    .option("startingOffsets", "latest") \
    .load()

# Transformar datos
mensajes = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# Procesamiento: calcular promedio del valor por usuario
promedio = mensajes.groupBy("usuario").agg(avg("valor").alias("promedio_valor"))

# Mostrar resultados en consola
query = promedio.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()