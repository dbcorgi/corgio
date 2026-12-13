//! Runtime integration tests. Each file checks one thing: end-to-end echo (`echo`), the rules for buffers and
//! sending (`buffers`), closing and dead numbers (`close`), receiving (`recv`), sending (`send`), disarming a
//! one-shot receive (`disarm`), connecting (`connect`), timers, messages, stopping, turns, and detaching
//! (`runtime`), settings (`builder`), connection distribution (`distribution`, `balance`), per-listening-socket
//! balance and `Handler::place` (`listen_balance`), CPU pinning (`placement`), messages (`message`), stopping
//! (`stop`), timers (`timer`), loop statistics (`loop_stats`), the listen backlog (`backlog`), file requests
//! (`files`), and a mixed load that is ignored by default (`stress`).
//!
//! Tests that affect the whole process or the system (`tests/accept_retry.rs`, which lowers the file descriptor
//! limit, `tests/signal.rs`, which installs a signal handler, and `tests/fairness`, which keeps connections full)
//! are each a separate binary so that they do not affect other tests.

mod common;

mod backlog;
mod balance;
mod buffers;
mod builder;
mod close;
mod connect;
mod disarm;
mod distribution;
mod echo;
mod files;
mod listen;
mod listen_balance;
mod loop_stats;
mod message;
mod placement;
mod recv;
mod reset;
mod rounds;
mod runtime;
mod send;
mod stop;
mod stopping;
mod stress;
mod timer;
