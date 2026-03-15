# kafka-local

Local Kafka development environment using Docker (KRaft mode — no Zookeeper).

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop) installed and running

## Services

| Service  | URL              | Description       |
| -------- | ---------------- | ----------------- |
| Kafka    | `localhost:9092` | Kafka broker      |
| Kafka UI | `localhost:8080` | Web management UI |

## Commands

**Start**

```bash
docker-compose up -d
```

**Stop**

```bash
docker-compose down
```

**Stop and remove data volumes** (resets Kafka state)

```bash
docker-compose down -v
```

**View logs**

```bash
docker-compose logs -f kafka
```
