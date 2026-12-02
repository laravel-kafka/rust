---
title: Consumer lag
weight: 11
---

The lag of a consumer group is the number of messages published to its topics that it has not consumed yet. A lag that keeps growing means its consumers can't keep up, or are not running. Use the `lag` method of a connection to get the lag of a consumer group on each partition of the given topics:

```rust no_run
use std::time::Duration;

use laravel_kafka as kafka;

async fn log_orders_lag() -> laravel_kafka::Result<()> {
    let partitions = kafka::default_connection()
        .lag("orders-group", ["orders"], Duration::from_secs(10))
        .await?;

    for partition in partitions {
        tracing::info!(
            topic = partition.topic.as_str(),
            partition = partition.partition,
            lag = partition.lag,
            "Consumer group lag"
        );
    }

    Ok(())
}
```

It returns a `Vec<PartitionLag>`, sorted by topic and partition, with the following fields:

| Field | Description |
| --- | --- |
| `topic` | The topic. |
| `partition` | The partition. |
| `committed_offset` | The offset of the next message the group consumes from the partition, or `None` when the group never committed an offset for it. |
| `low_watermark` | The offset of the oldest message still available in the partition. |
| `high_watermark` | The offset the next message published to the partition gets. |
| `lag` | How many messages the group has not consumed yet, or `None` when it never committed an offset for the partition. Where such a group starts reading depends on its `auto.offset.reset` option. |

The lag is read from the offsets the group committed, so it does not count the messages processed since the last commit. With auto commit, offsets are committed every `auto.commit.interval.ms`, 5 seconds by default.

The method does not join the consumer group, so it doesn't trigger a rebalance, and it works whether the consumers of the group are running or not. It queries the brokers for each partition, waiting up to the given timeout for each request. To check the lag on another cluster, call it on that [connection](/advanced-usage/connections), such as `kafka::connection("analytics").lag(..)`.

Running it from a scheduled command lets you keep track of the lag over time, and alert when it grows:

```rust no_run
use std::time::Duration;

use laravel::console::{Console, command};
use laravel_kafka as kafka;

/// Warn when the orders consumers fall behind.
#[command("orders:check-lag")]
pub async fn check_orders_lag(console: &mut Console) -> laravel::Result<()> {
    let partitions = kafka::default_connection()
        .lag("orders-group", ["orders"], Duration::from_secs(10))
        .await?;

    let lag: i64 = partitions.iter().filter_map(|partition| partition.lag).sum();

    if lag > 10_000 {
        console.warn(format!("The orders consumers are {lag} messages behind."));
    }

    Ok(())
}

fn main() {}
```

While consuming, each consumer can also report the lag of its own partitions through the `StatisticsReported` [event](/advanced-usage/events), once the `statistics.interval.ms` option is set.
