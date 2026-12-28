//! Starting the games of the matches every player has accepted.

use std::{collections::HashMap, time::Duration};
use tracing::error;

use anyhow::Context;
use proto::shuftle::table::v1alpha1::{self as wire, config::Game};
use redis::AsyncCommands;
use shuftlib::tressette::Tressette;
use tables::{NewTable, TableId};

use crate::{
    AnyTable, READY_CHANGES_KEY, READY_KEY, Store, is_entry_refused, line_key, notes::NoteFollower,
    offer_key, offer_rules_key, offer_seats_key, queue_key, table_writes, tressette_table,
};

impl Store {
    /// Opens a connection of its own for waiting on matches to start. Each read blocks for up to
    /// `block`, so a dead connection shows as a read that gets no answer in time.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the connection from opening or Valkey from answering, or why
    /// Valkey cannot block for `block`.
    pub async fn ready_follower(&self, block: Duration) -> anyhow::Result<ReadyFollower> {
        NoteFollower::new(self, "ready", READY_CHANGES_KEY, block)
            .await
            .map(|notes| ReadyFollower { notes })
    }

    /// Stores `table` as the game of the match `id`, and takes its players out of the queue.
    /// Starting a match again changes nothing: the first table stored stays.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from storing the game.
    pub async fn start_match(&self, id: TableId, table: &AnyTable) -> anyhow::Result<()> {
        let (mut pipe, config, players) = table_writes(id, table);
        let line = line_key(&config);
        for player in players {
            pipe.del(queue_key(player))
                .ignore()
                .del(offer_key(player))
                .ignore()
                .zrem(&line, player.to_string())
                .ignore();
        }
        pipe.srem(READY_KEY, id.to_string()).ignore();
        let mut connection = self.connection.clone();
        match pipe.query_async::<()>(&mut connection).await {
            // Refused steps mean the match has started, and the rest of the writes repeat.
            Err(error) if !is_entry_refused(&error) => {
                Err(error).with_context(|| format!("starting the game of the match {id}"))
            }
            _ => Ok(()),
        }
    }
}

/// A connection waiting for matches to start.
pub struct ReadyFollower {
    notes: NoteFollower,
}

impl ReadyFollower {
    /// Every match accepted by all its players whose game has not started, without those that
    /// cannot be read.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering.
    pub async fn matches(&mut self) -> anyhow::Result<Vec<ReadyMatch>> {
        let connection = &mut self.notes.connection;
        let ids: Vec<String> = connection
            .smembers(READY_KEY)
            .await
            .context("reading the matches to start")?;
        let mut matches = Vec::new();
        for id in ids {
            let (seats, rules): (HashMap<String, String>, Option<Vec<u8>>) = redis::pipe()
                .hgetall(offer_seats_key(&id))
                .get(offer_rules_key(&id))
                .query_async(connection)
                .await
                .with_context(|| format!("reading the match {id}"))?;
            // A match nobody started in time is gone.
            let Some(rules) = rules else {
                connection
                    .srem::<_, _, ()>(READY_KEY, &id)
                    .await
                    .with_context(|| format!("dropping the match {id}"))?;
                continue;
            };
            match ready_match(&id, &rules, seats) {
                Ok(accepted) => matches.push(accepted),
                // Left waiting: a server of another version may be able to read it.
                Err(error) => error!(error = format!("{error:#}"), "cannot read the match {id}"),
            }
        }
        Ok(matches)
    }

    /// Waits until a match is ready to start.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering.
    pub async fn wait(&mut self) -> anyhow::Result<()> {
        self.notes.wait().await
    }
}

/// The match `id` as stored, with its `rules` and `seats`.
fn ready_match(
    id: &str,
    rules: &[u8],
    seats: HashMap<String, String>,
) -> anyhow::Result<ReadyMatch> {
    let config = <wire::Config as prost::Message>::decode(rules)
        .context("the rules of a match should decode, as the server wrote them. This is a bug.")?;
    let table = match config
        .game
        .context("the rules of a match should name a game. This is a bug.")?
    {
        Game::Tressette(config) => AnyNewTable::Tressette(tressette_table(config, seats)?),
    };
    let id = id
        .parse()
        .with_context(|| format!("the match {id:?} should have a table id. This is a bug."))?;
    Ok(ReadyMatch { id, table })
}

/// A match every player has accepted, waiting for its game.
pub struct ReadyMatch {
    /// The id its game's table takes.
    pub id: TableId,
    /// Who sits where, under which rules.
    pub table: AnyNewTable,
}

/// A table about to start, in any game the server plays.
pub enum AnyNewTable {
    /// A game of tressette.
    Tressette(NewTable<Tressette>),
}
