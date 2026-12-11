---
title: Consumer lag
weight: 11
---

The lag of a consumer group is the number of messages published to its topics that it has not consumed yet. A lag that keeps growing means its consumers can't keep up, or are not running. Use the `lag` function to get the lag of a consumer group on each partition of the given topics. It uses the default connection, and `kafka::connection("name").lag(...)` uses another one:

```rust
use std::time::Duration;

use laravel_kafka as kafka;

let partitions = kafka::lag("orders-group", ["orders"], Duration::from_secs(10)).await?;

for partition in partitions {
    if let Some(lag) = partition.lag {
        tracing::info!("Partition {} of {} is {lag} messages behind.", partition.partition, partition.topic);
    }
}
```

```+parse
<x-sponsors.request-sponsor/>
```

It returns a `Vec<laravel_kafka::PartitionLag>`, sorted by topic and partition, with the following fields:

| Field | Description |
| --- | --- |
| `topic` | The topic. |
| `partition` | The partition. |
| `committed_offset` | The offset of the next message the group consumes from the partition, or `None` when the group never committed an offset for it. |
| `low_watermark` | The offset of the oldest message still available in the partition. |
| `high_watermark` | The offset the next message published to the partition gets. |
| `lag` | How many messages the group has not consumed yet, or `None` when it never committed an offset for the partition. Where such a group starts reading depends on its `auto.offset.reset` option. |

The lag is read from the offsets the group committed, so it does not count the messages processed since the last commit. With auto commit, offsets are committed every `auto.commit.interval.ms`, 5 seconds by default.

The method does not join the consumer group, so it doesn't trigger a rebalance, and it works whether the consumers of the group are running or not. It queries the brokers for each partition, waiting up to the timeout given as its third argument for each request. To check the lag on another cluster, call it on that [connection](connections.md), such as `kafka::connection("analytics")`. Running it from a scheduled command lets you keep track of the lag over time, and alert when it grows.

While consuming, each consumer can also report the lag of its own partitions through the `StatisticsReported` [event](events.md), once the `statistics.interval.ms` option is set.
