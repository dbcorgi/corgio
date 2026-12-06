//! Runtime integration tests. Each file checks one thing: end-to-end echo (`echo`), the rules for buffers and
//! sending (`buffers`), closing and dead numbers (`close`), receiving (`recv`), connecting (`connect`), timers,
//! messages, stopping, turns, and detaching (`runtime`), fairness under load (`fairness`), settings (`builder`),
//! connection distribution (`distribution`, `balance`), per-listening-socket balance and `Handler::place`
//! (`listen_balance`), CPU pinning (`placement`), messages (`message`), stopping (`stop`), timers (`timer`), loop
//! statistics (`loop_stats`), and a mixed load that is ignored by default (`stress`).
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
mod fairness;
mod listen_balance;
mod loop_stats;
mod message;
mod placement;
mod recv;
mod runtime;
mod stop;
mod stress;
mod timer;
