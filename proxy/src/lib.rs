//! Crucible Proxy - High-performance Valkey/Redis proxy.
//!
//! Uses io_uring for both client and backend connections with thread-per-core
//! architecture for maximum performance.

pub mod async_worker;
pub mod cache;
pub mod config;
mod framing;
pub mod metrics;
mod pttl;

pub mod logging;
pub mod signal;

pub use async_worker::run_async;
pub use config::Config;
