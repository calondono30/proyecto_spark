from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PruebaSpark") \
    .master("spark://maquinavirtual:7077") \
    .getOrCreate()

print("SparkSession creada correctamente.")

data = [("Andres", 80), ("Maria", 90), ("Juan", 75)]
df = spark.createDataFrame(data, ["Nombre", "Puntaje"])

df.show()

spark.stop()
