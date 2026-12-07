---
title: SASL Authentication
weight: 3
---

```+parse
<x-sponsors.request-sponsor/>
```

SASL allows your producers and your consumers to authenticate to your Kafka cluster, which verifies their identity.
It's also a secure way to enable your clients to endorse an identity.

SASL is configured per [connection](connections.md). It is used by the producer and by every consumer of the connection when credentials are set. The security protocol then becomes `SASL_SSL` when it is `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise, so setting credentials never removes the encryption of a connection. The `default` connection reads its credentials from your `.env` file, and the mechanism defaults to `PLAIN`:

```ini
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_MECHANISMS=SCRAM-SHA-512
KAFKA_USERNAME=username
KAFKA_PASSWORD=password
```

For other connections, give a `Sasl` to `ConnectionConfig::with_sasl`:

```rust
use laravel_kafka::{ConnectionConfig, Sasl, SaslMechanism, SecurityProtocol};

let connection = ConnectionConfig::new("analytics-kafka:9092")
    .with_security_protocol(SecurityProtocol::SaslSsl)
    .with_sasl(Sasl::new("username", "password", SaslMechanism::ScramSha512));
```

To use different credentials for a single consumer, you can use the `with_sasl` method of the consumer builder. The mechanism accepts the `laravel_kafka::SaslMechanism` enum, or its string value, and the security protocol the `laravel_kafka::SecurityProtocol` enum. The security protocol is optional: by default, `SASL_SSL` is used when the connection is encrypted, using `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise, so a consumer never connects with less encryption than its connection:

```rust
use laravel_kafka::{self as kafka, Sasl, SaslMechanism, SecurityProtocol};

let consumer = kafka::consumer(["orders"])
    .with_sasl(
        Sasl::new("username", "password", SaslMechanism::ScramSha512)
            .with_security_protocol(SecurityProtocol::SaslSsl),
    );
```

The available mechanisms are `Plain`, `ScramSha256`, `ScramSha512`, `Gssapi` and `OAuthBearer`. Producers have no `with_sasl` method, since every message published through a connection uses its producer. To publish with other credentials, add a connection for them. The `Debug` output of `Sasl` and `ConnectionConfig` hides the password.

### OAUTHBEARER Authentication

The OAUTHBEARER token refresh callback of the PHP package, which librdkafka invokes whenever it needs a fresh token, is not available in the Rust package, on connections or on consumers.

### TLS Authentication

For using TLS authentication with Laravel Kafka you can configure your connection using the following options:

```rust
use laravel_kafka::{ConnectionConfig, SecurityProtocol};

let connection = ConnectionConfig::new("kafka:9093")
    .with_security_protocol(SecurityProtocol::Ssl)
    .with_option("ssl.ca.location", "/some/location/kafka.crt")
    .with_option("ssl.certificate.location", "/some/location/client.crt")
    .with_option("ssl.key.location", "/some/location/client.key")
    .with_option("ssl.endpoint.identification.algorithm", "none");
```

librdkafka must be built with SSL support for these options to work, so enable the `ssl` feature of the crate (or `ssl-vendored`, which compiles OpenSSL from source). For Kerberos, enable the `gssapi` feature.
