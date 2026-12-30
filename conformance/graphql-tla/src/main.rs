//! An adapter between the [graphql-tla] conformance kit and `artemis-server`.
//!
//! The kit sends newline-delimited JSON on stdin: a schema, a document and,
//! one at a time, what each resolver should produce. The adapter builds a
//! [`artemis_server::Server`] for the schema with one resolver on every field.
//! Each resolver reports that it was called (`call`) and waits on a oneshot
//! channel that the main loop completes on the kit's `settle`.
//!
//! Everything runs on one thread, on the small executor in [`executor`], and
//! nothing but a message from the kit can wake a task. So after each message
//! the adapter polls every woken task until none is left, at which point the
//! engine is blocked on the kit, and says `idle`.
//!
//! See `README.md` for the capabilities claimed and how to run the kit.
//!
//! [graphql-tla]: https://github.com/JoviDeCroock/graphql-tla

mod coerce;
mod execute;
mod executor;
mod protocol;

use std::io::BufRead;

use artemis_core::json;
use artemis_server::Value;

use crate::coerce::{CoerceServers, Plain, answer_vector};
use crate::execute::{Servers, handle};
use crate::executor::{Tasks, run_until_stalled};
use crate::protocol::{CAPABILITIES, id_of_unreadable, member, send};

fn main() {
    send([
        ("type", "hello".into()),
        ("protocol", Value::Int(1)),
        (
            "name",
            concat!("artemis-server ", env!("CARGO_PKG_VERSION")).into(),
        ),
        (
            "capabilities",
            Value::List(CAPABILITIES.into_iter().map(Value::from).collect()),
        ),
    ]);

    let mut servers = Servers::new();
    let mut plain = Plain::default();
    let mut coerce = CoerceServers::default();
    let mut tasks = Tasks::new();
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let message = match json::parse(&line) {
            Ok(message) => message,
            // Artemis's JSON parser refuses a lone surrogate, which a Rust
            // string can't hold, so the implementation never sees the vector.
            Err(e) => {
                match id_of_unreadable(&line) {
                    Some(id) => send([
                        ("type", "result".into()),
                        ("id", id),
                        ("unsupported", Value::String(format!("lone surrogate: {e}"))),
                    ]),
                    None => eprintln!("artemis adapter: bad message: {e}"),
                }
                continue;
            }
        };
        let id = member(&message, "id").cloned().unwrap_or(Value::Null);
        if answer_vector(&mut plain, &mut coerce, &id, &message) {
            continue;
        }
        let idle = handle(&mut servers, &mut tasks, &id, &message);
        run_until_stalled(&mut tasks);
        if idle {
            send([("type", "idle".into()), ("id", id)]);
        }
    }
}
