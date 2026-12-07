---
title: Requirements
weight: 2
---

Laravel Kafka requires **Rust 1.99+** and **Laravel for Rust 0.1.2+**

This package talks to Kafka through [librdkafka](https://github.com/confluentinc/librdkafka), which is compiled from source and linked statically by default, so you need a C toolchain (a C compiler, `make` and the usual build tools) on the machine building your application. On Debian and Ubuntu, `build-essential` is enough. On macOS, the Xcode command line tools are. To link against the librdkafka installed on your system instead, enable the `dynamic-linking` feature, see [installation and setup](installation-and-setup.md#cargo-features).

```+parse
<x-sponsors.request-sponsor/>
```
