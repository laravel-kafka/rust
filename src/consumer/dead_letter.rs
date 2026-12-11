use crate::error::HandlerError;
use crate::message::{ConsumerMessage, Headers};

/// The headers added to the messages sent to the dead letter queue, describing where the message
/// came from and why it failed. Their names are the ones the PHP package uses, so PHP and Rust
/// services can read the dead letters of each other.
///
/// Header values are strings, so numbers are sent as strings. Timestamps are in milliseconds
/// since the Unix epoch, like Kafka timestamps. A consumer of the dead letter queue reads them to
/// find, or to reprocess, the original message:
///
/// ```
/// use laravel_kafka::{ConsumerMessage, DeadLetterHeaders};
///
/// fn original_position(message: &ConsumerMessage) -> Option<(&str, i64)> {
///     let topic = message.header(DeadLetterHeaders::ORIGINAL_TOPIC)?;
///     let offset = message.header(DeadLetterHeaders::ORIGINAL_OFFSET)?.parse().ok()?;
///
///     Some((topic, offset))
/// }
/// ```
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct DeadLetterHeaders;

impl DeadLetterHeaders {
    /// The topic the message was consumed from.
    pub const ORIGINAL_TOPIC: &'static str = "laravel-kafka::original-topic";

    /// The partition the message was consumed from.
    pub const ORIGINAL_PARTITION: &'static str = "laravel-kafka::original-partition";

    /// The offset of the message in its original partition.
    pub const ORIGINAL_OFFSET: &'static str = "laravel-kafka::original-offset";

    /// The Kafka timestamp of the original message, when it has one.
    pub const ORIGINAL_TIMESTAMP: &'static str = "laravel-kafka::original-timestamp";

    /// The group of the consumer that failed to handle the message, when it has one.
    pub const CONSUMER_GROUP: &'static str = "laravel-kafka::consumer-group";

    /// How many attempts were made to handle the message, counting the first one.
    pub const ATTEMPTS: &'static str = "laravel-kafka::attempts";

    /// When the message was sent to the dead letter queue.
    pub const FAILED_AT: &'static str = "laravel-kafka::failed-at";

    /// The name of the type of the error returned by the handler, see
    /// [`HandlerError::type_name`].
    pub const EXCEPTION_CLASS: &'static str = "laravel-kafka::exception-class";

    /// The message of the error returned by the handler, cut to its first 4 KB.
    pub const EXCEPTION_MESSAGE: &'static str = "laravel-kafka::exception-message";

    /// The code of the error returned by the handler, see [`HandlerError::with_code`].
    pub const EXCEPTION_CODE: &'static str = "laravel-kafka::exception-code";

    /// Every header above.
    const ALL: [&'static str; 10] = [
        Self::ORIGINAL_TOPIC,
        Self::ORIGINAL_PARTITION,
        Self::ORIGINAL_OFFSET,
        Self::ORIGINAL_TIMESTAMP,
        Self::CONSUMER_GROUP,
        Self::ATTEMPTS,
        Self::FAILED_AT,
        Self::EXCEPTION_CLASS,
        Self::EXCEPTION_MESSAGE,
        Self::EXCEPTION_CODE,
    ];

    /// Error messages can be large, such as database errors holding a whole query. A dead letter
    /// larger than `message.max.bytes` is rejected, which would stop the consumer on every attempt.
    const MAX_EXCEPTION_MESSAGE_BYTES: usize = 4096;

    /// Whether `name` is one of the headers above.
    fn is_reserved(name: &str) -> bool {
        Self::ALL.contains(&name)
    }

    /// Build the headers of a dead letter: the headers of the consumed message, then the context
    /// of the error, then the headers above, which the context can't overwrite. A header above
    /// that is unknown, such as the group of a consumer without one, is left out, even when the
    /// consumed message had it, so a dead letter never describes an older failure.
    pub(crate) fn build(
        message: &ConsumerMessage,
        error: &HandlerError,
        group: Option<&str>,
        failed_at: i64,
    ) -> Headers {
        let mut headers = message.headers().clone();
        headers.retain(|key, _| !Self::is_reserved(key));

        for (key, value) in error.context() {
            if !Self::is_reserved(key) {
                headers.insert(key.clone(), value.clone());
            }
        }

        let error_message = error.message();
        let error_message = &error_message[..error_message.floor_char_boundary(Self::MAX_EXCEPTION_MESSAGE_BYTES)];

        let dead_letter_headers = [
            (Self::ORIGINAL_TOPIC, Some(message.topic_name().to_owned())),
            (Self::ORIGINAL_PARTITION, Some(message.partition().to_string())),
            (Self::ORIGINAL_OFFSET, Some(message.offset().to_string())),
            // Kafka reports -1 for messages without a timestamp.
            (
                Self::ORIGINAL_TIMESTAMP,
                message
                    .timestamp()
                    .filter(|timestamp| *timestamp >= 0)
                    .map(|timestamp| timestamp.to_string()),
            ),
            (Self::CONSUMER_GROUP, group.map(str::to_owned)),
            (Self::ATTEMPTS, Some(message.attempts().to_string())),
            (Self::FAILED_AT, Some(failed_at.to_string())),
            (Self::EXCEPTION_CLASS, Some(error.type_name().to_owned())),
            (Self::EXCEPTION_MESSAGE, Some(error_message.to_owned())),
            (Self::EXCEPTION_CODE, Some(error.code().to_string())),
        ];

        for (name, value) in dead_letter_headers {
            if let Some(value) = value {
                headers.insert(name.to_owned(), value);
            }
        }

        headers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(message: &ConsumerMessage, error: &HandlerError, group: Option<&str>) -> Headers {
        DeadLetterHeaders::build(message, error, group, 1_800_000_000_123)
    }

    #[test]
    fn it_describes_the_original_message_and_the_last_failed_attempt() {
        let message = ConsumerMessage::new("orders")
            .with_partition(3)
            .with_offset(42)
            .with_timestamp(1_700_000_000_000)
            .with_header("x-trace", "trace")
            .with_attempts(3);

        let headers = build(&message, &HandlerError::msg("fail").with_code(7), Some("billing"));

        let expected: Vec<(&str, &str)> = vec![
            ("x-trace", "trace"),
            (DeadLetterHeaders::ORIGINAL_TOPIC, "orders"),
            (DeadLetterHeaders::ORIGINAL_PARTITION, "3"),
            (DeadLetterHeaders::ORIGINAL_OFFSET, "42"),
            (DeadLetterHeaders::ORIGINAL_TIMESTAMP, "1700000000000"),
            (DeadLetterHeaders::CONSUMER_GROUP, "billing"),
            (DeadLetterHeaders::ATTEMPTS, "3"),
            (DeadLetterHeaders::FAILED_AT, "1800000000123"),
            (DeadLetterHeaders::EXCEPTION_CLASS, "HandlerError"),
            (DeadLetterHeaders::EXCEPTION_MESSAGE, "fail"),
            (DeadLetterHeaders::EXCEPTION_CODE, "7"),
        ];
        let headers: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();

        assert_eq!(headers, expected);
    }

    #[test]
    fn it_omits_what_is_unknown() {
        let without_timestamp = ConsumerMessage::new("orders").with_timestamp(-1);
        let with_no_timestamp = ConsumerMessage::new("orders");

        for message in [without_timestamp, with_no_timestamp] {
            let headers = build(&message, &HandlerError::msg("fail"), None);

            assert!(!headers.contains_key(DeadLetterHeaders::ORIGINAL_TIMESTAMP));
            assert!(!headers.contains_key(DeadLetterHeaders::CONSUMER_GROUP));
            assert_eq!(headers[DeadLetterHeaders::ORIGINAL_OFFSET], "0");
            assert_eq!(headers[DeadLetterHeaders::ATTEMPTS], "1");
        }
    }

    #[test]
    fn it_names_the_type_of_the_original_error() {
        #[derive(Debug)]
        struct DiskFull;

        impl std::fmt::Display for DiskFull {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("disk full")
            }
        }

        impl std::error::Error for DiskFull {}

        let headers = build(&ConsumerMessage::new("orders"), &HandlerError::new(DiskFull), None);

        assert_eq!(
            headers[DeadLetterHeaders::EXCEPTION_CLASS],
            std::any::type_name::<DiskFull>()
        );
        assert_eq!(headers[DeadLetterHeaders::EXCEPTION_MESSAGE], "disk full");
        assert_eq!(headers[DeadLetterHeaders::EXCEPTION_CODE], "0");
    }

    #[test]
    fn it_cuts_long_error_messages_without_splitting_characters() {
        let error = HandlerError::msg(format!("a{}", "é".repeat(5000)));

        let headers = build(&ConsumerMessage::new("orders"), &error, None);

        assert_eq!(headers[DeadLetterHeaders::EXCEPTION_MESSAGE].len(), 4095);
    }

    #[test]
    fn the_context_overwrites_original_headers_but_not_the_dead_letter_headers() {
        let message = ConsumerMessage::new("orders")
            .with_offset(5)
            .with_header("x-original", "original")
            .with_header("laravel-kafka::message-id", "message-id");
        let error = HandlerError::msg("fail")
            .with_context("x-original", "overwritten")
            .with_context("x-order-id", "42")
            .with_context(DeadLetterHeaders::ORIGINAL_OFFSET, "spoofed")
            .with_context(DeadLetterHeaders::CONSUMER_GROUP, "spoofed");

        let headers = build(&message, &error, None);

        assert_eq!(headers["x-original"], "overwritten");
        assert_eq!(headers["x-order-id"], "42");
        assert_eq!(headers["laravel-kafka::message-id"], "message-id");
        assert_eq!(headers[DeadLetterHeaders::ORIGINAL_OFFSET], "5");
        assert!(!headers.contains_key(DeadLetterHeaders::CONSUMER_GROUP));
    }

    #[test]
    fn dead_letters_consumed_again_describe_their_last_failure() {
        let dead_letter = ConsumerMessage::new("orders-dlq")
            .with_header(DeadLetterHeaders::ORIGINAL_TOPIC, "orders")
            .with_header(DeadLetterHeaders::CONSUMER_GROUP, "billing")
            .with_header(DeadLetterHeaders::ORIGINAL_TIMESTAMP, "1700000000000");

        let headers = build(&dead_letter, &HandlerError::msg("fail"), None);

        assert_eq!(headers[DeadLetterHeaders::ORIGINAL_TOPIC], "orders-dlq");
        assert!(!headers.contains_key(DeadLetterHeaders::CONSUMER_GROUP));
        assert!(!headers.contains_key(DeadLetterHeaders::ORIGINAL_TIMESTAMP));
    }
}
