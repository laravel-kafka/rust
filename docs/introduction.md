---
title: Introduction
weight: 1
---

Do you use Kafka in your Rust projects? Most Kafka clients give you a lot of power, but very little help: you end up writing the same producer setup, consumer loop, retry logic and dead letter queue handling over and over again, and testing all of that is painful.

This package provides a nice way of producing and consuming kafka messages in your [Laravel for Rust](https://crates.io/crates/laravel-rust) applications. It is a port of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package, follows its v3 API, and is built on top of [rdkafka](https://crates.io/crates/rdkafka). If you already know the PHP package, see [migrating from the PHP package](migrating-from-the-php-package.md).

## We have badges!

<section class="article_badges">
    <a href="https://crates.io/crates/laravel-kafka-rs"><img src="https://img.shields.io/crates/v/laravel-kafka-rs.svg" alt="Latest version on crates.io"></a>
    <a href="https://docs.rs/laravel-kafka-rs"><img src="https://img.shields.io/docsrs/laravel-kafka-rs" alt="Documentation on docs.rs"></a>
    <a href="https://github.com/mateusjunges/laravel-kafka-rs/blob/master/LICENSE"><img src="https://img.shields.io/badge/license-MIT-brightgreen.svg?style=flat" alt="License"></a>
</section>


```+parse
<x-sponsors.request-sponsor/>
```
