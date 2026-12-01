---
title: Requirements
weight: 2
---

Laravel Kafka requires **Rust 1.99+**, because [Laravel for Rust](https://crates.io/crates/laravel-rust) (the `laravel-rust` crate, version 0.1.2 or later) requires it. The crate uses the 2024 edition, and runs on a [tokio](https://tokio.rs) runtime. Inside a Laravel application, the framework starts the runtime for you. Outside an application, run your code on a tokio runtime, for example with `#[tokio::main]`.

The package depends on `laravel-rust` with its default features disabled, as the framework asks of packages, so installing it doesn't add Inertia or MiniJinja to your application.

The package talks to Kafka through [librdkafka](https://github.com/confluentinc/librdkafka), using the [rdkafka](https://crates.io/crates/rdkafka) crate. By default, librdkafka is compiled from source and linked statically, so you need a C toolchain (a C compiler, `make` and the usual build tools) on the machine building your application. On Debian and Ubuntu, `build-essential` is enough. On macOS, the Xcode command line tools are.

If you would rather link against a librdkafka installed on your system, enable the `dynamic-linking` feature. In that case the system library must be recent enough for the rdkafka crate, and it must be available at runtime on every machine running your application.

Some librdkafka capabilities need extra system libraries, and are enabled through Cargo features. SSL needs OpenSSL (`ssl`, or `ssl-vendored` to build OpenSSL from source), Kerberos authentication needs the GSSAPI libraries (`gssapi`), and building librdkafka with CMake instead of its own build system needs CMake (`cmake-build`). See [installation and setup](/installation-and-setup) for the full list of features.
