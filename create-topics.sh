#!/bin/bash

# Esperar a que Kafka esté listo
echo "Esperando a que Kafka inicie..."
sleep 10

# Conectar a Kafka y crear los 3 tópicos
echo "Creando tópicos..."

docker exec kafka kafka-topics --create \
  --bootstrap-server kafka:9092 \
  --topic TOPICO_ALUMNOS \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

docker exec kafka kafka-topics --create \
  --bootstrap-server kafka:9092 \
  --topic TOPICO_PROFESORES \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

docker exec kafka kafka-topics --create \
  --bootstrap-server kafka:9092 \
  --topic TOPICO_DIRECTORES \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

echo "✓ Tópicos creados exitosamente"

# Listar los tópicos para verificar
echo ""
echo "Tópicos existentes:"
docker exec kafka kafka-topics --list --bootstrap-server kafka:9092
