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

## Running the Services

### 1. Start Kafka

```bash
docker-compose up -d
```

### 2. Initialize topics

Run once after starting Kafka (or any time you need to reset topics):

```bash
node init-kafka.js
```

### 3. Start the producer

```bash
node producer-service.js
```

### 4. Start one or more consumers

Open separate terminals for each consumer instance:

```bash
# Terminal 1
node consumer-service.js

# Terminal 2
node consumer-service.js
```

Each consumer in the same group gets assigned different partitions. With 3 partitions and 2 consumers, one consumer handles 2 partitions and the other handles 1.

### 5. Start the notification service

```bash
node notification-service.js
```

Listens to the `notifications` topic and handles both "order placed" events (from the producer) and "order completed" events (from the consumer service).

### 6. Send test orders

```bash
for i in {1..10}; do
  curl -s -X POST http://localhost:3000/orders \
    -H "Content-Type: application/json" \
    -d "{\"userId\":\"user$i\",\"items\":[\"item-a\",\"item-b\"],\"totalAmount\":$((i * 10))}"
done
```

Each `userId` hashes to a partition — orders from the same user always go to the same partition and are processed in order. Watch the consumer terminals to see messages distributed across instances.
