---
title: Consumer groups
weight: 4
---

Kafka consumers belonging to the same consumer group share a group id. The consumers in a group divide the topic partitions as fairly amongst themselves as possible, so that each partition is consumed by a single consumer of the group.

To attach your consumer to a consumer group, declare it with the `group_id` option:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], group_id = "foo")]
pub async fn store_order(message: ConsumerMessage) {}

fn main() {}
```

The `--groupId` option of the `kafka:consume` command replaces the declared group. For a consumer built in code, use the `with_consumer_group_id` method:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["orders"]).with_consumer_group_id("foo");
}
```

Every consumer joins a group. Without a group id, it uses the `consumer_group_id` of your `KafkaConfig`, read from the `KAFKA_CONSUMER_GROUP_ID` environment variable (`group` by default). Consumers that only read [assigned partitions](/consuming-messages/assigning-partitions) can leave the group out with `without_consumer_group`.

### Partition assignment strategies

You can configure how Kafka assigns partitions to the consumers of your group with a rebalance strategy. This is a builder option, so it applies to consumers built in code:

```rust no_run
use laravel_kafka::{self as kafka, RebalanceStrategy};

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_consumer_group_id("my-group")
        .with_rebalance_strategy(RebalanceStrategy::RoundRobin);
}
```

The strategy is sent to librdkafka as the `partition.assignment.strategy` option. These are the available strategies:

| Strategy | Option value | Description |
|---|---|---|
| `RebalanceStrategy::Range` | `range` | Assigns partitions on a per topic basis, dividing the partitions of each topic evenly among consumers. |
| `RebalanceStrategy::RoundRobin` | `roundrobin` | Distributes all partitions across all consumers in a round robin fashion. |
| `RebalanceStrategy::CooperativeSticky` | `cooperative-sticky` | Keeps existing assignments during a rebalance, and moves partitions incrementally, so consumers keep the partitions they don't lose. |

When you don't set a strategy, librdkafka uses its default, `range,roundrobin`. All the members of a group must use compatible strategies.

`RebalanceStrategy::Sticky` exists for parity with the PHP package, but librdkafka only accepts `range`, `roundrobin` and `cooperative-sticky`, so a consumer using it fails when it starts consuming. Use `CooperativeSticky` instead.

Strategy names can also be parsed from strings, which is handy when they come from configuration:

```rust no_run
use laravel_kafka::{self as kafka, RebalanceStrategy};

fn example() -> laravel_kafka::Result<()> {
    let strategy: RebalanceStrategy = "cooperative-sticky".parse()?;

    let builder = kafka::consumer(["orders"])
        .with_consumer_group_id("my-group")
        .with_rebalance_strategy(strategy);

    Ok(())
}
```

Or set the strategy using the raw option:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_consumer_group_id("my-group")
        .with_option("partition.assignment.strategy", "cooperative-sticky");
}
```

With the `cooperative-sticky` strategy, the consumer assigns and revokes partitions incrementally during a rebalance, instead of revoking its whole assignment. The package handles both protocols for you.
