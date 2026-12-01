---
title: SASL Authentication
weight: 3
---

SASL allows your producers and your consumers to authenticate to your Kafka cluster, which verifies their identity.

### Consumers run by `kafka:consume`

The `kafka:consume` command reads the SASL settings from the configuration. When `KAFKA_USERNAME` and `KAFKA_PASSWORD` are set, every consumer it runs authenticates with them, using the `KAFKA_MECHANISMS` mechanism and the `KAFKA_SECURITY_PROTOCOL` protocol (or the `--securityProtocol` option). So a consumer declared with `#[consumer]` only needs your `.env` file:

```bash
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_MECHANISMS=SCRAM-SHA-512
KAFKA_USERNAME=username
KAFKA_PASSWORD=password
```

### Producers and consumers built in code

Builders do not read the SASL settings from the configuration. Pass a `Sasl` value to the `with_sasl` method of a consumer or producer builder:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Sasl};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn consume_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_sasl(Sasl::new("username", "password", "SCRAM-SHA-512"))
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

The security protocol used with SASL is `SASL_PLAINTEXT` by default. You can set it to `SASL_SSL`:

```rust no_run
use laravel_kafka::{self as kafka, Sasl};

async fn publish_order() -> laravel_kafka::Result<()> {
    let sasl = Sasl::new("username", "password", "PLAIN").with_security_protocol("SASL_SSL");

    kafka::publish()
        .on_topic("orders")
        .with_sasl(sasl)
        .with_body_key("id", 1)
        .send()
        .await
}
```

The SASL options are only sent to librdkafka when the security protocol is `SASL_PLAINTEXT` or `SASL_SSL`. On a consumer, the security protocol of `with_sasl` takes priority over the one set with `with_security_protocol`. The `Debug` output of `Sasl` hides the password, so it is safe to log.

To reuse the settings of your `.env` file, read them with `kafka::config()`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerBuilder, Sasl};

fn orders_consumer() -> ConsumerBuilder {
    let config = kafka::config();
    let builder = kafka::consumer(["orders"]);

    match (config.sasl.username, config.sasl.password) {
        (Some(username), Some(password)) => builder.with_sasl(
            Sasl::new(username, password, config.sasl.mechanisms).with_security_protocol(config.security_protocol),
        ),
        _ => builder,
    }
}
```

### OAUTHBEARER Authentication

The PHP package lets you register an OAUTHBEARER token refresh callback. This callback is not available in the Rust package yet.

### TLS Authentication

To authenticate with TLS, set the librdkafka SSL options, including `security.protocol`. Consumers built in code take them with `with_options`, and producers with `with_config_options`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerBuilder, ProducerBuilder};

const TLS: [(&str, &str); 5] = [
    ("security.protocol", "SSL"),
    ("ssl.ca.location", "/some/location/kafka.crt"),
    ("ssl.certificate.location", "/some/location/client.crt"),
    ("ssl.key.location", "/some/location/client.key"),
    ("ssl.endpoint.identification.algorithm", "none"),
];

fn consumer() -> ConsumerBuilder {
    kafka::consumer(["orders"]).with_options(TLS)
}

fn producer() -> ProducerBuilder {
    kafka::publish().on_topic("orders").with_config_options(TLS)
}
```

Note that `with_security_protocol` does not set the `security.protocol` option by itself. Like in the PHP package, it is only used together with SASL.

librdkafka must be built with SSL support for these options to work, so enable the `ssl` feature (or `ssl-vendored`, which compiles OpenSSL from source). For Kerberos, enable the `gssapi` feature.
