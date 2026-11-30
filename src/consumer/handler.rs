//! Message handlers, middlewares and queued handlers.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::future::BoxFuture;

use crate::consumer::Consumer;
use crate::error::{Error, HandlerError, HandlerResult, Result};
use crate::message::ConsumerMessage;
use crate::support::{NativeSleeper, Sleeper};

/// A message handler, the equivalent of the consumer classes of the PHP package.
///
/// Closures can be used as handlers with [`crate::ConsumerBuilder::with_handler`]. Implement
/// this trait to customize what happens when a message fails, the key used for the dead
/// letter queue, or to queue the handler.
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

    /// Called when the handler fails. Returning an error sends the message to the dead
    /// letter queue, when one is configured. Returning `Ok` marks the message as handled.
    async fn failed(&self, message: &ConsumerMessage, error: &HandlerError) -> HandlerResult {
        let _ = message;
        Err(error.clone())
    }

    /// The key used when the message is sent to the dead letter queue.
    fn producer_key(&self, message: &ConsumerMessage) -> Option<Vec<u8>> {
        message.raw_key().map(<[u8]>::to_vec)
    }

    /// Return queue options to handle messages on a queue, like handlers implementing
    /// `ShouldQueue` in the PHP package. Queued handlers are dispatched with the
    /// [`QueueAdapter`] of the factory.
    fn should_queue(&self) -> Option<QueueOptions> {
        None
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
/// [`Section<T>`](laravel::config::Section).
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

/// An async function or closure that handles messages.
///
/// It takes the [`ConsumerMessage`], followed by up to twelve [`HandlerArgument`]s: the
/// [`Consumer`], services as `Inject<T>` and config sections as `Section<T>`. It returns `()`
/// or a `laravel::Result<()>`. Implement [`Handler`] instead to customize what happens when a
/// message fails.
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
    label = "expected an async function taking a `ConsumerMessage`",
    note = "a handler takes a `ConsumerMessage`, then the `Consumer`, `Inject<T>` services or `Section<T>` config sections, and returns `()` or `laravel::Result<()>`"
)]
pub trait HandlerFn<Args>: Send + Sync + 'static {
    /// Resolve the handler's arguments, then call it.
    fn call(&self, message: ConsumerMessage, consumer: Consumer) -> impl Future<Output = HandlerResult> + Send;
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
#[async_trait]
pub trait Middleware: Send + Sync + 'static {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult;
}

pub(crate) struct ClosureMiddleware<F>(pub(crate) F);

#[async_trait]
impl<F, Fut> Middleware for ClosureMiddleware<F>
where
    F: Fn(ConsumerMessage, Next) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = HandlerResult> + Send + 'static,
{
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        (self.0)(message, next).await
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

/// The handler and its middlewares.
pub(crate) struct Pipeline {
    pub(crate) handler: Arc<dyn Handler>,
    pub(crate) middlewares: Vec<Arc<dyn Middleware>>,
}

impl Pipeline {
    /// Handle the message, or dispatch it to the queue when the handler should be queued.
    pub(crate) async fn handle(self: &Arc<Self>, message: ConsumerMessage, consumer: Consumer) -> HandlerResult {
        if let Some(options) = self.handler.should_queue() {
            let queue = consumer.queue_adapter();
            let job = QueuedMessage {
                pipeline: self.clone(),
                message,
                options,
            };

            return queue.dispatch(job).await.map_err(HandlerError::from);
        }

        self.run(message, consumer).await
    }

    pub(crate) async fn run(self: &Arc<Self>, message: ConsumerMessage, consumer: Consumer) -> HandlerResult {
        Next {
            pipeline: self.clone(),
            index: 0,
            consumer,
        }
        .run(message)
        .await
    }
}

/// The connection and queue a queued handler is dispatched to.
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

/// A message to be handled by a queued handler.
pub struct QueuedMessage {
    pipeline: Arc<Pipeline>,
    message: ConsumerMessage,
    options: QueueOptions,
}

impl QueuedMessage {
    pub fn message(&self) -> &ConsumerMessage {
        &self.message
    }

    pub fn options(&self) -> &QueueOptions {
        &self.options
    }

    /// Run the middlewares and the handler. Like the PHP package, queued handlers do not
    /// run inside the consumer, so they receive a detached consumer.
    pub async fn handle(self) -> HandlerResult {
        self.pipeline.run(self.message, Consumer::detached()).await
    }
}

/// Dispatches queued handlers. Implement it to push messages to the queue of your framework.
#[async_trait]
pub trait QueueAdapter: Send + Sync + 'static {
    async fn dispatch(&self, job: QueuedMessage) -> Result<()>;
}

/// Handles queued messages in the background. This is the default adapter.
///
/// Inside a Laravel application, the message is handled with [`laravel::task::background`],
/// so the handler keeps the application context and the application's shutdown waits for it.
/// Outside an application, it is handled on a tokio task.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioQueue;

#[async_trait]
impl QueueAdapter for TokioQueue {
    async fn dispatch(&self, job: QueuedMessage) -> Result<()> {
        let work = async move {
            let topic = job.message.topic_name().to_owned();
            let offset = job.message.offset();

            job.handle().await.inspect_err(|error| {
                tracing::error!(target: "laravel_kafka", topic, offset, %error, "A queued handler failed");
            })
        };

        if laravel::context::Context::current().is_some() {
            return laravel::task::background(async move {
                work.await.map_err(|error| laravel::Error::msg(error.message()))
            })
            .map_err(|error| Error::Queue(format!("{error:#}")));
        }

        tokio::spawn(work);

        Ok(())
    }
}

/// Decides how a [`RetryableHandler`] retries a failed message.
pub trait RetryStrategy: Send + Sync + 'static {
    fn maximum_retries(&self) -> u32;

    fn initial_delay(&self) -> Duration;

    fn use_exponential_backoff(&self) -> bool;
}

/// Retries six times, starting with a one second delay that doubles after each attempt.
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultRetryStrategy;

impl RetryStrategy for DefaultRetryStrategy {
    fn maximum_retries(&self) -> u32 {
        6
    }

    fn initial_delay(&self) -> Duration {
        Duration::from_secs(1)
    }

    fn use_exponential_backoff(&self) -> bool {
        true
    }
}

/// Wraps a handler, retrying it when it fails.
pub struct RetryableHandler<H> {
    handler: H,
    strategy: Box<dyn RetryStrategy>,
    sleeper: Box<dyn Sleeper>,
}

impl<H: Handler> RetryableHandler<H> {
    pub fn new(handler: H, strategy: impl RetryStrategy) -> Self {
        Self {
            handler,
            strategy: Box::new(strategy),
            sleeper: Box::new(NativeSleeper),
        }
    }

    pub fn with_sleeper(mut self, sleeper: impl Sleeper) -> Self {
        self.sleeper = Box::new(sleeper);
        self
    }
}

#[async_trait]
impl<H: Handler> Handler for RetryableHandler<H> {
    async fn handle(&self, message: ConsumerMessage, consumer: Consumer) -> HandlerResult {
        let mut delay = self.strategy.initial_delay();
        let mut retries = 0;

        loop {
            match self.handler.handle(message.clone(), consumer.clone()).await {
                Ok(()) => return Ok(()),
                Err(_) if retries < self.strategy.maximum_retries() => {
                    self.sleeper.sleep(delay).await;
                    retries += 1;

                    if self.strategy.use_exponential_backoff() {
                        delay *= 2;
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn failed(&self, message: &ConsumerMessage, error: &HandlerError) -> HandlerResult {
        self.handler.failed(message, error).await
    }

    fn producer_key(&self, message: &ConsumerMessage) -> Option<Vec<u8>> {
        self.handler.producer_key(message)
    }

    fn should_queue(&self) -> Option<QueueOptions> {
        self.handler.should_queue()
    }
}
