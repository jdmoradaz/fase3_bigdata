from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, count, stddev
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

# Crear sesión de Spark
spark = SparkSession.builder \
    .appName("DIA_Streaming_Analysis") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print(" Spark Streaming iniciado...\n")

# Schema EXACTO para las columnas que envía el productor
schema = StructType([
    StructField("Label", IntegerType(), True),
    StructField("MolWt", DoubleType(), True),
    StructField("TPSA", DoubleType(), True),
    StructField("SMILES", StringType(), True)
])

# Lectura desde Kafka en streaming
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "drug_data") \
    .load()

df_casted = df.selectExpr("CAST(value AS STRING) as json_str")

df_parsed = df_casted.select(from_json(col("json_str"), schema).alias("data")).select("data.*")

# Análisis en tiempo real: propiedades químicas por tipo
result = df_parsed.groupBy("Label").agg(
    count("*").alias("Total_Medicamentos"),
    avg("MolWt").alias("Promedio_MolWt"),
    avg("TPSA").alias("Promedio_TPSA"),
    stddev("MolWt").alias("Desviacion_MolWt")
)

# Salida continua en consola
query = result.writeStream \
    .outputMode("complete") \
    .format("console") \
    .trigger(processingTime="5 seconds") \
    .start()

query.awaitTermination()

