from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, stddev

# Crear la sesión de Spark
spark = SparkSession.builder.appName("DIA_Batch_Analysis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Cargar dataset local
file_path = "/home/vboxuser/DIA_trainingset_RDKit_descriptors.csv"
df = spark.read.csv(file_path, header=True, inferSchema=True)

print(" Datos cargados correctamente\n")
df.printSchema()

# Limpieza de datos básicos
df_clean = df.dropna(subset=["Label", "MolWt", "TPSA"])
print(f"\n Registros después de limpiar nulos: {df_clean.count()}\n")

# Transformación: selección de columnas relevantes
df_sel = df_clean.select("Label", "MolWt", "TPSA")

print("\n Vista previa de los datos seleccionados:\n")
df_sel.show(10)

# Análisis exploratorio (EDA)
print("\n Estadísticas generales del dataset:\n")
df_sel.describe().show()

print("\n Estadísticas químicas por Label (0 = No autoinmune, 1 = Sí autoinmune):\n")
result = df_sel.groupBy("Label").agg(
    count("*").alias("Total"),
    avg("MolWt").alias("Promedio_Masa_Molecular"),
    avg("TPSA").alias("Promedio_TPSA"),
    stddev("MolWt").alias("Desviacion_Peso_Molecular")
)
result.show()

# Finalizar Spark
spark.stop()
print("\n Procesamiento batch ejecutado correctamente")
