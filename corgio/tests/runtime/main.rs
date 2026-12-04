//! Runtime integration tests. Each file checks one thing: end-to-end echo (`echo`), the rules for buffers and
//! sending (`buffers`), closing and dead numbers (`close`), receiving (`recv`), connecting (`connect`), timers,
//! messages, stopping, turns, and detaching (`runtime`), groups and shares (`groups`), settings (`builder`),
//! connection distribution (`distribution`, `balance`), CPU pinning (`placement`), messages (`message`),
//! stopping (`stop`), and timers (`timer`).
//!
//! Tests that affect the whole process (`tests/accept_retry.rs`, which lowers the file descriptor limit, and
//! `tests/signal.rs`, which installs a signal handler) are each a separate binary so that they do not affect
//! other tests.

mod common;

mod balance;
mod buffers;
mod builder;
mod close;
mod connect;
mod distribution;
mod echo;
mod groups;
mod message;
mod placement;
mod recv;
mod runtime;
mod stop;
mod timer;
