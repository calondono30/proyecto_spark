from pyspark.sql import SparkSession
from pyspark.sql.functions import avg

spark = SparkSession.builder \
    .appName("BatchProcessing") \
    .master("spark://maquinavirtual:7077") \
    .getOrCreate()

# Leer dataset almacenado
df = spark.read.csv("/home/calondono/proyecto_spark/datasets/mensajes.csv", header=True, inferSchema=True)

df.show(5)

# Calcular promedio de valores
resultado = df.groupBy("usuario").agg(avg("valor").alias("promedio_valor"))
resultado.show()

# Guardar resultado
resultado.write.mode("overwrite").csv("/home/calondono/proyecto_spark/output/promedios")

spark.stop()