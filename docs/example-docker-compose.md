---
title: Example docker-compose file
weight: 7
---

If you want to quickly try this package locally, you'll need a Kafka cluster running on your machine. The quickest way to achieve that is by using [docker](https://docs.docker.com/). This is the `docker-compose.yml` file of the repository, which runs a single Kafka broker in KRaft mode (no ZooKeeper) and a schema registry:

```yml
services:
  kafka:
    image: apache/kafka:3.9.0
    ports:
      - "${KAFKA_PORT:-9092}:9092"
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
      - "${SCHEMA_REGISTRY_PORT:-8081}:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:29092
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
```

Start it with:

```bash
docker compose up -d
```

The broker listens on `localhost:9092`, which is the default value of `KAFKA_BROKERS`, or on the port set in `KAFKA_PORT`, and creates topics the first time they are used. The schema registry, used by the [Avro serializers](/producing-messages/custom-serializers), listens on `http://localhost:8081`. Containers on the same network reach the broker at `kafka:29092`.

If you want a full Confluent Platform stack, with Control Center, ksqlDB and Kafka Connect, use the `docker-compose.yml` file of the [PHP package documentation](https://github.com/mateusjunges/laravel-kafka/blob/master/docs/example-docker-compose.md) instead. The package connects to it the same way.
