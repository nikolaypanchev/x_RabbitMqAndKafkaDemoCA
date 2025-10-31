# MessagingSideBySide (.NET 8)
Side-by-side **RabbitMQ** and **Kafka** examples in C#.

- RabbitMQ uses `RabbitMQ.Client`.
- Kafka uses `Confluent.Kafka` (connecting to Redpanda, a Kafka-compatible broker).
- `docker-compose.yml` spins up **RabbitMQ** (ports 5672/15672) and **Redpanda** (Kafka at `localhost:19092`).

## Prereqs
- .NET 8 SDK
- Docker Desktop running (WSL2 engine on Windows)

## Start the brokers
```bash
docker compose up -d
# Rabbit UI: http://localhost:15672 (guest/guest)
# Kafka (Redpanda) bootstrap for host apps: localhost:19092
```

## RabbitMQ: run consumer then producer
```bash
# Consumer
dotnet run --project src/Rabbit.Consumer -- --queue demo-queue
# Producer (sends 10 JSON messages)
dotnet run --project src/Rabbit.Producer -- --queue demo-queue
```

## Kafka: run consumer then producer
```bash
# Consumer
dotnet run --project src/Kafka.Consumer -- --topic demo-topic --group demo-group
# Producer (sends 10 JSON events)
dotnet run --project src/Kafka.Producer -- --topic demo-topic
```

### Configuration
All apps support env vars and CLI flags.

**RabbitMQ env vars**: `RABBIT_HOST` (localhost), `RABBIT_USER` (guest), `RABBIT_PASS` (guest), `RABBIT_VHOST` (/), `RABBIT_PORT` (5672)  
Flags: `--queue`, `--prefetch`, `--auto-ack`, `--count`, `--message`, `--delay-ms` (producer)

**Kafka env vars**: `KAFKA_BOOTSTRAP` (localhost:19092), `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SASL_MECHANISM` (optional)  
Flags: `--topic`, `--group` (consumer), `--count`, `--message`, `--delay-ms` (producer)

## Notes
- RabbitMQ queue is durable; producer marks messages persistent; consumer uses manual acks by default.
- Kafka producer enables idempotence and acks=all; consumer uses earliest offset and commits automatically (configurable).
- Redpanda exposes **internal** broker at `redpanda:9092` for containers and **outside** at `localhost:19092` for host apps—use the latter from your .NET apps.
