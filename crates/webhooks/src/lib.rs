//! Webhook delivery: signing, secrets at rest, endpoint checks and the delivery worker.
//!
//! Guarantees: at-least-once delivery, in event order per subscription (and so per
//! contract). A failing event blocks later ones until it succeeds or is dead-lettered.

pub mod net;
pub mod secret;
pub mod signature;
mod worker;

pub use net::{UrlError, validate_url};
pub use secret::{SecretBox, SecretError};
pub use worker::{Payload, Worker, WorkerConfig, WorkerError, backoff, describe_metrics};
