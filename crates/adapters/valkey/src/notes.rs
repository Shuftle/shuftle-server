//! Waiting for the note that a list has grown.

use std::time::Duration;

use anyhow::Context;
use redis::{
    AsyncCommands,
    aio::MultiplexedConnection,
    streams::{StreamRangeReply, StreamReadOptions, StreamReadReply},
};

use crate::{NO_ENTRY, Store};

/// How many entries a stream of notes keeps: one is enough to wake those waiting.
pub(crate) const NOTE_ENTRIES: usize = 1;

/// A connection waiting for notes on a stream. Only a note's arrival matters.
pub(crate) struct NoteFollower {
    pub(crate) connection: MultiplexedConnection,
    /// The stream the notes arrive on.
    stream: &'static str,
    /// How long each read blocks, in milliseconds.
    block_ms: usize,
    /// The id of the last note read.
    last: String,
}

impl NoteFollower {
    /// Opens a connection of its own, named `follow:<followed>`, for waiting on notes on `stream`.
    /// Each read blocks for up to `block`.
    pub(crate) async fn new(
        store: &Store,
        followed: &str,
        stream: &'static str,
        block: Duration,
    ) -> anyhow::Result<Self> {
        let (mut connection, block_ms) = store.blocking_connection(followed, block).await?;
        // Read before what the notes are about is: a note in between then ends the first wait.
        let latest: StreamRangeReply = connection
            .xrevrange_count(stream, "+", "-", NOTE_ENTRIES)
            .await
            .with_context(|| format!("reading the last note on {stream}"))?;
        let last = latest
            .ids
            .into_iter()
            .next()
            .map_or_else(|| NO_ENTRY.to_owned(), |entry| entry.id);
        Ok(Self {
            connection,
            stream,
            block_ms,
            last,
        })
    }

    /// Waits until a note arrives.
    pub(crate) async fn wait(&mut self) -> anyhow::Result<()> {
        let options = StreamReadOptions::default().block(self.block_ms);
        loop {
            let reply: Option<StreamReadReply> = self
                .connection
                .xread_options(&[self.stream], &[&self.last], &options)
                .await
                .with_context(|| format!("waiting for a note on {}", self.stream))?;
            let latest = reply
                .and_then(|reply| reply.keys.into_iter().next())
                .and_then(|stream| stream.ids.into_iter().next_back());
            if let Some(entry) = latest {
                self.last = entry.id;
                return Ok(());
            }
        }
    }
}
