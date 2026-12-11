//! Message handlers and middlewares.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use futures::future::BoxFuture;

use crate::consumer::Consumer;
use crate::error::{HandlerError, HandlerResult};
use crate::message::ConsumerMessage;

/// A message handler, the equivalent of the `Handler` contract of the PHP package.
///
/// Functions and closures can be used as handlers too. Implement this trait to be notified of
/// the messages that fail. Both are given to [`crate::ConsumerBuilder::with_handler`].
///
/// ```
/// use laravel_kafka::{Consumer, ConsumerMessage, Handler, HandlerError, HandlerResult};
///
/// struct ProcessOrder;
///
/// #[laravel_kafka::async_trait]
/// impl Handler for ProcessOrder {
///     async fn handle(&self, message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
///         let order_id = message.body()["id"].as_u64().ok_or(HandlerError::msg("Missing order id"))?;
///         println!("Processing order {order_id}");
///         Ok(())
///     }
/// }
/// ```
#[async_trait]
pub trait Handler: Send + Sync + 'static {
    /// Handle the message.
    async fn handle(&self, message: ConsumerMessage, consumer: Consumer) -> HandlerResult;

    /// Called when a message is handled as failed, once its retries are used, before it is
    /// sent to the dead letter queue, skipped, or stops the consumer. It can't change what
    /// happens to the message: an error it returns is reported, and the message is handled as
    /// failed anyway.
    async fn failed(&self, message: &ConsumerMessage, error: &HandlerError) -> HandlerResult {
        let _ = (message, error);
        Ok(())
    }
}

/// What a handler function may return: `()` or `laravel::Result<()>`.
///
/// Any error converts into a `laravel::Error` with `?`, a [`HandlerError`] included, which
/// keeps its code and context for the dead letter queue headers.
pub trait HandlerOutput: Send {
    /// Turn the value returned by the handler into a [`HandlerResult`].
    fn into_handler_result(self) -> HandlerResult;
}

impl HandlerOutput for () {
    fn into_handler_result(self) -> HandlerResult {
        Ok(())
    }
}

impl HandlerOutput for laravel::Result<()> {
    fn into_handler_result(self) -> HandlerResult {
        self.map_err(HandlerError::from_laravel)
    }
}

/// An argument a handler function receives after the message: the [`Consumer`], a service
/// from the container as [`Inject<T>`](laravel::container::Inject), or a config section as
/// [`Section<T>`](struct@laravel::config::Section).
pub trait HandlerArgument: Sized + Send + 'static {
    /// Resolve the argument for the handler named `handler`.
    fn resolve(consumer: Consumer, handler: &'static str) -> impl Future<Output = HandlerResult<Self>> + Send;
}

impl HandlerArgument for Consumer {
    fn resolve(consumer: Consumer, _handler: &'static str) -> impl Future<Output = HandlerResult<Self>> + Send {
        std::future::ready(Ok(consumer))
    }
}

fn outside_application<T>(handler: &str) -> HandlerResult<T> {
    Err(HandlerError::msg(format!(
        "The handler `{handler}` injects services, so it must run inside a Laravel application: in a console command, a request, or `Application::scope`."
    )))
}

impl<T: ?Sized + Send + Sync + 'static> HandlerArgument for laravel::container::Inject<T> {
    async fn resolve(_consumer: Consumer, handler: &'static str) -> HandlerResult<Self> {
        if laravel::context::Context::current().is_none() {
            return outside_application(handler);
        }

        <Self as laravel::container::__Injectable>::resolve(handler)
            .await
            .map_err(HandlerError::from_laravel)
    }
}

impl<T: Send + Sync + 'static> HandlerArgument for laravel::config::Section<T> {
    async fn resolve(_consumer: Consumer, handler: &'static str) -> HandlerResult<Self> {
        if laravel::context::Context::current().is_none() {
            return outside_application(handler);
        }

        <Self as laravel::container::__Injectable>::resolve(handler)
            .await
            .map_err(HandlerError::from_laravel)
    }
}

/// A message handler given to [`crate::ConsumerBuilder::with_handler`]: an async function or
/// closure, or a type implementing [`Handler`].
///
/// A function takes the [`ConsumerMessage`], followed by up to twelve [`HandlerArgument`]s:
/// the [`Consumer`], services as `Inject<T>` and config sections as `Section<T>`. It returns
/// `()` or a `laravel::Result<()>`. Implement [`Handler`] instead to customize what happens
/// when a message fails.
///
/// ```
/// use laravel::container::Inject;
/// use laravel_kafka::{Consumer, ConsumerMessage};
///
/// pub struct Orders;
///
/// impl Orders {
///     async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
///         Ok(())
///     }
/// }
///
/// async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
///     orders.store(message.body()).await
/// }
///
/// async fn commit_manually(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
///     consumer.commit(&message).await?;
///     Ok(())
/// }
///
/// async fn reject(message: ConsumerMessage) -> laravel::Result<()> {
///     Err(laravel_kafka::HandlerError::msg("Rejected").with_code(422).into())
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't a Kafka message handler",
    label = "expected an async function taking a `ConsumerMessage`, or a type implementing `Handler`",
    note = "a handler function takes a `ConsumerMessage`, then the `Consumer`, `Inject<T>` services or `Section<T>` config sections, and returns `()` or `laravel::Result<()>`"
)]
pub trait HandlerFn<Args>: Send + Sync + 'static {
    /// Resolve the handler's arguments, then call it.
    fn call(&self, message: ConsumerMessage, consumer: Consumer) -> impl Future<Output = HandlerResult> + Send;

    /// Turn the handler into the [`Handler`] the consumer runs.
    #[doc(hidden)]
    fn into_handler(self) -> Arc<dyn Handler>
    where
        Self: Sized,
        Args: 'static,
    {
        Arc::new(FnHandler(self, PhantomData))
    }
}

/// The arguments of a [`HandlerFn`] implemented by a [`Handler`] type, which receives the
/// message and the consumer.
#[doc(hidden)]
pub struct HandlerType;

impl<H: Handler> HandlerFn<HandlerType> for H {
    fn call(&self, message: ConsumerMessage, consumer: Consumer) -> impl Future<Output = HandlerResult> + Send {
        self.handle(message, consumer)
    }

    fn into_handler(self) -> Arc<dyn Handler> {
        Arc::new(self)
    }
}

macro_rules! handler_fn {
    ($($arg:ident),*) => {
        impl<F, Fut, R, $($arg,)*> HandlerFn<($($arg,)*)> for F
        where
            F: Fn(ConsumerMessage, $($arg),*) -> Fut + Send + Sync + 'static,
            Fut: Future<Output = R> + Send,
            R: HandlerOutput,
            $($arg: HandlerArgument,)*
        {
            #[allow(unused_variables)]
            async fn call(&self, message: ConsumerMessage, consumer: Consumer) -> HandlerResult {
                let handler = std::any::type_name::<F>();

                self(message, $(<$arg as HandlerArgument>::resolve(consumer.clone(), handler).await?),*)
                    .await
                    .into_handler_result()
            }
        }
    };
}

handler_fn!();
handler_fn!(A1);
handler_fn!(A1, A2);
handler_fn!(A1, A2, A3);
handler_fn!(A1, A2, A3, A4);
handler_fn!(A1, A2, A3, A4, A5);
handler_fn!(A1, A2, A3, A4, A5, A6);
handler_fn!(A1, A2, A3, A4, A5, A6, A7);
handler_fn!(A1, A2, A3, A4, A5, A6, A7, A8);
handler_fn!(A1, A2, A3, A4, A5, A6, A7, A8, A9);
handler_fn!(A1, A2, A3, A4, A5, A6, A7, A8, A9, A10);
handler_fn!(A1, A2, A3, A4, A5, A6, A7, A8, A9, A10, A11);
handler_fn!(A1, A2, A3, A4, A5, A6, A7, A8, A9, A10, A11, A12);

/// A [`HandlerFn`] used as a [`Handler`].
pub(crate) struct FnHandler<H, Args>(pub(crate) H, pub(crate) PhantomData<fn() -> Args>);

#[async_trait]
impl<H, Args> Handler for FnHandler<H, Args>
where
    H: HandlerFn<Args>,
    Args: 'static,
{
    async fn handle(&self, message: ConsumerMessage, consumer: Consumer) -> HandlerResult {
        self.0.call(message, consumer).await
    }
}

pub(crate) struct NoopHandler;

#[async_trait]
impl Handler for NoopHandler {
    async fn handle(&self, _message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
        Ok(())
    }
}

/// A consumer middleware. Middlewares run before the handler, in the order they were added.
///
/// Async closures taking the message and the [`Next`] step of the pipeline are middlewares
/// too, so both are given to [`crate::ConsumerBuilder::with_middleware`].
///
/// ```
/// use laravel_kafka::{ConsumerMessage, HandlerResult, Middleware, Next};
///
/// struct LogMessages;
///
/// #[laravel_kafka::async_trait]
/// impl Middleware for LogMessages {
///     async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
///         println!("Consuming offset {}", message.offset());
///         next.run(message).await
///     }
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't a Kafka consumer middleware",
    label = "expected a type implementing `Middleware`, or an async closure taking a `ConsumerMessage` and a `Next`",
    note = "a middleware closure takes the `ConsumerMessage` and the `Next` step, and returns a `HandlerResult`, such as `next.run(message).await`"
)]
#[async_trait]
pub trait Middleware: Send + Sync + 'static {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult;
}

#[async_trait]
impl<F, Fut> Middleware for F
where
    F: Fn(ConsumerMessage, Next) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = HandlerResult> + Send + 'static,
{
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        self(message, next).await
    }
}

/// The rest of the middleware pipeline.
pub struct Next {
    pipeline: Arc<Pipeline>,
    index: usize,
    consumer: Consumer,
}

impl Next {
    /// Pass the message to the next middleware, or to the handler.
    pub fn run(self, message: ConsumerMessage) -> BoxFuture<'static, HandlerResult> {
        Box::pin(async move {
            match self.pipeline.middlewares.get(self.index).cloned() {
                Some(middleware) => {
                    let next = Next {
                        pipeline: self.pipeline.clone(),
                        index: self.index + 1,
                        consumer: self.consumer,
                    };

                    middleware.handle(message, next).await
                }
                None => self.pipeline.handler.handle(message, self.consumer).await,
            }
        })
    }

    /// The consumer handling the message.
    pub fn consumer(&self) -> &Consumer {
        &self.consumer
    }
}

pub(crate) type FailureCallback = Arc<dyn Fn(&ConsumerMessage, &HandlerError) + Send + Sync>;

/// The handler, its middlewares, and the callbacks notified of failed messages.
pub(crate) struct Pipeline {
    pub(crate) handler: Arc<dyn Handler>,
    pub(crate) middlewares: Vec<Arc<dyn Middleware>>,
    pub(crate) on_failure: Vec<FailureCallback>,
}

impl Pipeline {
    pub(crate) async fn run(self: &Arc<Self>, message: ConsumerMessage, consumer: Consumer) -> HandlerResult {
        Next {
            pipeline: self.clone(),
            index: 0,
            consumer,
        }
        .run(message)
        .await
    }

    /// Notify the handler and the failure callbacks that a message failed. They can't change
    /// what happens to the message, so their failures are reported instead of returned, with
    /// the failed message as context.
    pub(crate) async fn failed(&self, error: &HandlerError, context: &crate::support::FailureContext<'_>) {
        let message = context.message;

        if let Err(failure) = self.handler.failed(message, error).await {
            crate::support::report_failure(failure, context);
        }

        for callback in &self.on_failure {
            callback(message, error);
        }
    }
}

/// The queue connection and queue name of a queued consumer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueueOptions {
    pub connection: Option<String>,
    pub queue: Option<String>,
}

impl QueueOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn on_connection(mut self, connection: impl Into<String>) -> Self {
        self.connection = Some(connection.into());
        self
    }

    pub fn on_queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }
}
