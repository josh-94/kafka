# Kafka Demo (Consola + Web)

Este proyecto cumple la tarea de:

- Crear y usar 3 topicos:
	- TOPICO_ALUMNOS
	- TOPICO_PROFESORES
	- TOPICO_DIRECTORES
- Enviar mensajes eligiendo topico en:
	- Consola
	- Web

## 1) Levantar el entorno

```bash
docker-compose down -v
docker-compose build --no-cache
docker-compose up -d
docker-compose ps
```

Servicios esperados:

- zookeeper
- kafka
- kafka-ui
- kafka-consumer
- kafka-web-producer

Nota: el productor de consola no inicia automaticamente; se ejecuta cuando lo necesites.

## 2) Crear los 3 topicos

```bash
docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 --topic TOPICO_ALUMNOS --partitions 1 --replication-factor 1 --if-not-exists
docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 --topic TOPICO_PROFESORES --partitions 1 --replication-factor 1 --if-not-exists
docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 --topic TOPICO_DIRECTORES --partitions 1 --replication-factor 1 --if-not-exists
```

Verificacion:

```bash
docker exec kafka kafka-topics --list --bootstrap-server kafka:9092
```

## 3) Envio por CONSOLA

Ejecuta el productor de consola en modo interactivo:

```bash
docker-compose run --rm producer
```

Flujo:

1. Elige topico (1, 2 o 3).
2. Escribe mensajes y Enter.
3. Escribe `exit` para terminar.

## 4) Envio por WEB

Abre en navegador:

- http://localhost:8081

Flujo:

1. Selecciona topico.
2. Escribe mensaje.
3. Presiona "Enviar mensaje".

## 5) Ver consumo de mensajes

En otra terminal:

```bash
docker logs -f kafka-consumer
```

## 6) Ver topicos y mensajes en Kafka UI

Abre en navegador:

- http://localhost:8080

## 7) Detener todo

```bash
docker-compose down
```