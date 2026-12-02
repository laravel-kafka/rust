---
title: SASL Authentication
weight: 3
---

SASL allows your producers and your consumers to authenticate to your Kafka cluster, which verifies their identity. It's also a secure way to enable your clients to endorse an identity.

SASL is configured per [connection](/advanced-usage/connections). It is used by the producer and by every consumer of the connection when credentials are set. The security protocol then becomes `SASL_SSL` when it is `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise, so setting credentials never removes the encryption of a connection.

The `default` connection reads its credentials from your `.env` file. They are used when `KAFKA_USERNAME` is set, and the mechanism defaults to `PLAIN`:

```ini
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_MECHANISMS=SCRAM-SHA-512
KAFKA_USERNAME=username
KAFKA_PASSWORD=password
```

For other connections, give a `Sasl` value to `ConnectionConfig::with_sasl`. The mechanism accepts the `SaslMechanism` enum, or its string value, and the security protocol the `SecurityProtocol` enum:

```rust no_run
use laravel_kafka::{ConnectionConfig, Sasl, SaslMechanism, SecurityProtocol};

fn analytics_connection(username: String, password: String) -> ConnectionConfig {
    ConnectionConfig::new("analytics-kafka:9092")
        .with_security_protocol(SecurityProtocol::SaslSsl)
        .with_sasl(Sasl::new(username, password, SaslMechanism::ScramSha512))
}
```

Add the connection in `with_config`, as shown in [connections](/advanced-usage/connections). The available mechanisms are `SaslMechanism::Plain`, `ScramSha256`, `ScramSha512`, `Gssapi` and `OAuthBearer`. The available security protocols are `SecurityProtocol::Plaintext`, `Ssl`, `SaslPlaintext` and `SaslSsl`.

To use different credentials for a single consumer, use the `with_sasl` method of the consumer builder. By default, `SASL_SSL` is used when the connection is encrypted, using `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise, so a consumer never connects with less encryption than its connection. To use another security protocol, set it on the credentials with `with_security_protocol`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Sasl, SaslMechanism, SecurityProtocol};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn consume_orders() -> laravel_kafka::Result<()> {
    let sasl = Sasl::new("username", "password", SaslMechanism::ScramSha512)
        .with_security_protocol(SecurityProtocol::SaslSsl);

    kafka::consumer(["orders"])
        .with_sasl(sasl)
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

Producers have no `with_sasl` method: every message published through a connection uses the producer of the connection, and its credentials. To publish with other credentials, add a connection for them. The `Debug` output of `Sasl` and of `ConnectionConfig` hides the password, so they are safe to log.

### OAUTHBEARER Authentication

The PHP package lets you register an OAUTHBEARER token refresh callback, which librdkafka invokes whenever it needs a fresh token. This callback is not ported to the Rust package, on connections or on consumers.

### TLS Authentication

To authenticate with TLS, use the `Ssl` security protocol, and set the librdkafka SSL options on the connection:

```rust no_run
use laravel_kafka::{ConnectionConfig, SecurityProtocol};

fn tls_connection() -> ConnectionConfig {
    ConnectionConfig::new("kafka:9093")
        .with_security_protocol(SecurityProtocol::Ssl)
        .with_option("ssl.ca.location", "/some/location/kafka.crt")
        .with_option("ssl.certificate.location", "/some/location/client.crt")
        .with_option("ssl.key.location", "/some/location/client.key")
        .with_option("ssl.endpoint.identification.algorithm", "none")
}
```

librdkafka must be built with SSL support for these options to work, so enable the `ssl` feature (or `ssl-vendored`, which compiles OpenSSL from source). For Kerberos, enable the `gssapi` feature.
