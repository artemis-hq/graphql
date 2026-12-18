// Generated resolver, list-stream, and subscription traits are statically typed:
// - `PersonResolvers::posts` (configured with `list_stream_async`) is missing from
//   `MissingStream`, and `WholeStream` returns the whole `Vec` instead of a stream
//   and returns `String` instead of `Option<Person>` from `friend`.
// - `SubscriptionResolvers::greetings` streams `String` instead of `Person`, omits
//   `greetings_event`, and `names_event` returns `Person` instead of `String`.
#[allow(dead_code)]
#[rustfmt::skip]
#[path = "../snapshots/behaviour.rs"]
mod schema;

use artemis_server::stream::{Stream, iter};
use artemis_server::{Ctx, Error, StreamItem};

struct MissingStream;

impl schema::PersonResolvers for MissingStream {
    fn friend(&self, _: &Ctx<'_>, _: &schema::Person) -> Result<Option<schema::Person>, Error> {
        Ok(None)
    }
}

struct WholeStream;

impl schema::PersonResolvers for WholeStream {
    fn friend(&self, _: &Ctx<'_>, _: &schema::Person) -> Result<String, Error> {
        Ok(String::new())
    }

    async fn posts(
        &self,
        _: &Ctx<'_>,
        _: &schema::Person,
        _: schema::PersonPostsArgs,
    ) -> Result<Vec<Option<String>>, Error> {
        Ok(Vec::new())
    }
}

struct BadSubscriptions;

impl schema::SubscriptionResolvers for BadSubscriptions {
    fn person(
        &self,
        _: &Ctx<'_>,
        _: schema::SubscriptionPersonArgs,
    ) -> Result<impl Stream<Item: StreamItem<Option<schema::Person>>> + Send + use<>, Error> {
        Ok(iter(std::iter::empty::<Option<schema::Person>>()))
    }

    fn greetings(
        &self,
        _: &Ctx<'_>,
        _: schema::SubscriptionGreetingsArgs,
    ) -> Result<impl Stream<Item: StreamItem<String>> + Send + use<>, Error> {
        Ok(iter(std::iter::empty::<String>()))
    }

    fn names(
        &self,
        _: &Ctx<'_>,
    ) -> Result<impl Stream<Item: StreamItem<schema::Person>> + Send + use<>, Error> {
        Ok(iter(std::iter::empty::<schema::Person>()))
    }

    async fn names_event(
        &self,
        _: &Ctx<'_>,
        event: schema::Person,
    ) -> Result<schema::Person, Error> {
        Ok(event)
    }
}

fn main() {}
