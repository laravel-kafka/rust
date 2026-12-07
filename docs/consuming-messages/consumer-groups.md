---
title: Consumer groups
weight: 4
---

Kafka consumers belonging to the same consumer group share a group id. The consumers in a group divides the topic partitions as fairly amongst themselves as possible by establishing that each partition is only consumed by a single consumer from the group.

```+parse
<x-sponsors.request-sponsor/>
```

To attach your consumer to a consumer group, you can use the method `with_group_id` to specify the consumer group id:

```rust
use laravel_kafka as kafka;

let consumer = kafka::consumer(["orders"]).with_group_id("foo");
```

A consumer declared with `#[consumer]` takes the group in its `group` option, as in `#[consumer(topics = ["orders"], group = "foo")]`.

When no group is given, consumers use the group of their [connection](../advanced-usage/connections.md), defined by its `consumer.group_id` setting (the `KAFKA_CONSUMER_GROUP_ID` environment variable, for the default connection). By default, it is named after your application, from the `APP_NAME` environment variable in lowercase with dashes (`My Shop` becomes `my-shop`), so different applications consuming from the same cluster don't join the same group by accident.

Consumers that only read [assigned partitions](assigning-partitions.md) can leave the group out with the `without_consumer_group` method.

### Kafka Consumer Group Rebalancing

Watch how Kafka automatically redistributes partitions among consumers when the consumer group changes. Add or remove consumers to see the rebalancing process in action.

```+parse
<x-docs.animation.rebalance />
```

### Partition Assignment Strategies

You can configure how Kafka assigns partitions to consumers in your consumer group by specifying a rebalance strategy:

```rust
use laravel_kafka::{self as kafka, RebalanceStrategy};

let consumer = kafka::consumer(["orders"])
    .with_group_id("my-group")
    .with_rebalance_strategy(RebalanceStrategy::RoundRobin);
```

The strategy is set as the `partition.assignment.strategy` option. When you don't set one, librdkafka uses its default, `range,roundrobin`. All the members of a group must use compatible strategies.

#### Available Strategies

- **Range** (`RebalanceStrategy::Range`): Assigns partitions on a per topic basis by dividing partitions evenly among consumers.
- **Round Robin** (`RebalanceStrategy::RoundRobin`): Distributes partitions evenly across all consumers in a round robin fashion.
- **Sticky** (`RebalanceStrategy::Sticky`): Maintains balanced assignments while preserving existing assignments during rebalancing. librdkafka only accepts `range`, `roundrobin` and `cooperative-sticky`, so a consumer using this strategy fails when it starts consuming. Use `CooperativeSticky` instead.
- **Cooperative Sticky** (`RebalanceStrategy::CooperativeSticky`): Same as sticky but allows cooperative rebalancing for reduced downtime. Partitions are assigned and revoked incrementally, so consumers keep the partitions they don't lose, and the package handles both protocols for you.

#### Examples

```rust
use laravel_kafka::{self as kafka, RebalanceStrategy};

// Using Range strategy
let consumer = kafka::consumer(["orders"])
    .with_group_id("my-group")
    .with_rebalance_strategy(RebalanceStrategy::Range);

// Using Round Robin for better distribution
let consumer = kafka::consumer(["orders"])
    .with_group_id("my-group")
    .with_rebalance_strategy(RebalanceStrategy::RoundRobin);

// Using Cooperative Sticky for minimal downtime
let consumer = kafka::consumer(["orders"])
    .with_group_id("my-group")
    .with_rebalance_strategy(RebalanceStrategy::CooperativeSticky);
```

You can also parse strategy names from strings, which is handy when they come from configuration:

```rust
use laravel_kafka::{self as kafka, RebalanceStrategy};

let strategy: RebalanceStrategy = "cooperative-sticky".parse()?;

let consumer = kafka::consumer(["orders"])
    .with_group_id("my-group")
    .with_rebalance_strategy(strategy);
```

Or set the strategy using raw options:

```rust
use laravel_kafka as kafka;

let consumer = kafka::consumer(["orders"])
    .with_group_id("my-group")
    .with_option("partition.assignment.strategy", "cooperative-sticky");
```
