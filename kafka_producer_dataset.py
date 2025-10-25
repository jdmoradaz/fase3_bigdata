from kafka import KafkaProducer
import pandas as pd
import json
import time

# Ruta del dataset REAL
file_path = "/home/vboxuser/DIA_trainingset_RDKit_descriptors.csv"

# Cargar dataset desde CSV
df = pd.read_csv(file_path)

# Seleccionar solo columnas necesarias para streaming
columns_to_send = ["Label", "MolWt", "TPSA", "SMILES"]
df = df[columns_to_send].dropna()

# Configurar productor Kafka con JSON
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(" Enviando datos a Kafka... (Ctrl + C para detener)\n")

for _, row in df.iterrows():
    data = row.to_dict()
    producer.send('drug_data', value=data)
    print("Enviado:", data)
    time.sleep(0.5)  # velocidad controlada para streaming

print(" Envío finalizado")
producer.flush()

