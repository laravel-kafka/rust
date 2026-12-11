---
title: Example docker-compose file
weight: 7
---

To try this package locally, you need a Kafka broker running on your machine. The quickest way is [Docker](https://docs.docker.com/). This is the `docker-compose.yml` file of the repository, which runs a single Kafka broker in KRaft mode, so it does not need ZooKeeper, and a schema registry for the [Avro serializers](producing-messages/custom-serializers.md#using-the-avro-serializer):

```yml
services:
  kafka:
    image: apache/kafka:4.4.0
    ports:
      - "127.0.0.1:${KAFKA_PORT:-9092}:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:29092,CONTROLLER://:9093,PLAINTEXT_HOST://:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:${KAFKA_PORT:-9092}
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

  schema-registry:
    image: confluentinc/cp-schema-registry:7.7.1
    depends_on:
      - kafka
    ports:
      - "127.0.0.1:${SCHEMA_REGISTRY_PORT:-8081}:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:29092
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
```

Start it with `docker compose up -d`. Topics are created the first time a message is published to them. The file has no volume, so topics and messages are lost when the containers are removed with `docker compose down`. You can leave the `schema-registry` service out if you don't use Avro.

The broker listens on two addresses:

- `localhost:9092`, the default value of `KAFKA_BROKERS`, for your application running directly on your machine. Set `KAFKA_PORT` to use another port. An application running in a container can't reach it there.
- `kafka:29092`, for your application running in a container of the same Compose project. Set `KAFKA_BROKERS=kafka:29092` there.

The schema registry listens on `http://localhost:8081`, or on the port set in `SCHEMA_REGISTRY_PORT`, and on `http://schema-registry:8081` from the other containers. Both ports are only reachable from your machine.

To manage topics, use the Kafka scripts shipped in the image:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic orders --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic orders --from-beginning
```
