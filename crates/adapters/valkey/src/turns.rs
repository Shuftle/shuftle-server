//! The time limit of turns: when each one runs out, and the tables whose turn has.

use std::{collections::HashMap, time::Duration};

use anyhow::Context;
use prost::Message;
use proto::shuftle::table::v1alpha1 as wire;
use redis::{AsyncCommands, Cmd, streams::StreamRangeReply};
use tables::{StepNo, TableId};
use tracing::error;

use crate::{AnyTable, Store, config_key, read_table, seats_key, steps_key};

/// How long a seat has to finish its turn.
const TURN_TIME: Duration = Duration::from_secs(30);

/// The key of the set of tables with a turn running, each scored by when it runs out.
const TURNS_KEY: &str = "turns:deadlines";

/// Saves the steps of a table and when its turn runs out, both or neither.
const SAVE_STEPS: &str = r"
        redis.call('XADD', KEYS[1], ARGV[1], unpack(ARGV, 4))
        if ARGV[3] == 'end' then
            redis.call('ZREM', KEYS[2], ARGV[2])
        elseif ARGV[3] ~= '' then
            local now = redis.call('TIME')
            redis.call('ZADD', KEYS[2], now[1] * 1000000 + now[2] + ARGV[3], ARGV[2])
        end
";

/// What saved steps do to the time of the turn.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Turn {
    /// A turn starts, with its full time.
    Start,
    /// The turn goes on.
    Keep,
    /// No turn follows: the game is over.
    End,
}

/// The command saving `records`, the steps the table `id` took after step `after`.
pub(crate) fn save_steps(
    id: TableId,
    after: StepNo,
    records: &[wire::StepRecord],
    turn: Turn,
) -> Cmd {
    let mut save = redis::cmd("EVAL");
    save.arg(SAVE_STEPS)
        .arg(2)
        .arg(steps_key(id))
        .arg(TURNS_KEY)
        .arg(format!("{}-0", after.0 + 1))
        .arg(id.to_string())
        .arg(match turn {
            Turn::Start => TURN_TIME.as_micros().to_string(),
            Turn::Keep => String::new(),
            Turn::End => "end".to_owned(),
        });
    for (step_no, record) in (after.0 + 1..).zip(records) {
        save.arg(step_no.to_string()).arg(record.encode_to_vec());
    }
    save
}

/// A timed turn as read: its deadline, the time now, and the table's config, seats and steps.
type TurnReading = (
    Option<u64>,
    (u64, u64),
    Option<Vec<u8>>,
    HashMap<String, String>,
    StreamRangeReply,
);

/// What the turns running out call for.
pub enum NextTurn {
    /// The turn at this table has run out.
    Overdue {
        /// The table's id.
        id: TableId,
        /// The table as it stood with the turn run out.
        table: AnyTable,
    },
    /// No turn can run out before this long.
    Due(Duration),
}

impl Store {
    /// The table whose turn ran out first, or else how long until a turn can, counting those
    /// that start meanwhile.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering, or why the table cannot be read.
    pub async fn next_turn(&self) -> anyhow::Result<NextTurn> {
        let mut connection = self.connection.clone();
        // Each turn of the loop drops a turn nothing waits on, until one stands.
        loop {
            let earliest: Vec<String> = connection
                .zrange(TURNS_KEY, 0, 0)
                .await
                .context("reading the turn to run out first")?;
            let Some(id) = earliest.first() else {
                // No turn started from now on can run out sooner.
                return Ok(NextTurn::Due(TURN_TIME));
            };
            let id: TableId = id.parse().with_context(|| {
                format!("the timed turn {id:?} should name a table. This is a bug.")
            })?;
            // The deadline and the table are read at the same moment, so that a turn taken
            // meanwhile is not mistaken for the one run out.
            let (deadline, (seconds, microseconds), config, seats, steps): TurnReading =
                redis::pipe()
                    .atomic()
                    .zscore(TURNS_KEY, id.to_string())
                    .cmd("TIME")
                    .get(config_key(id))
                    .hgetall(seats_key(id))
                    .xrange_all(steps_key(id))
                    .query_async(&mut connection)
                    .await
                    .with_context(|| format!("reading the turn at table {id}"))?;
            // The game ended meanwhile.
            let Some(deadline) = deadline else {
                continue;
            };
            let left = time_left(deadline, seconds, microseconds);
            if !left.is_zero() {
                return Ok(NextTurn::Due(left));
            }
            // A table nobody played for too long is gone.
            let Some(config) = config else {
                connection
                    .zrem::<_, _, ()>(TURNS_KEY, id.to_string())
                    .await
                    .with_context(|| format!("dropping the turn at table {id}"))?;
                continue;
            };
            match read_table(&config, seats, &steps) {
                Ok(table) => return Ok(NextTurn::Overdue { id, table }),
                // Tried again a turn later, so that the turns behind it are played.
                Err(error) => {
                    error!(error = format!("{error:#}"), "cannot read table {id}");
                    let now = Duration::from_secs(seconds) + Duration::from_micros(microseconds);
                    let later = u64::try_from((now + TURN_TIME).as_micros())
                        .context("the deadline should fit a u64. This is a bug.")?;
                    redis::cmd("ZADD")
                        .arg(TURNS_KEY)
                        .arg("XX")
                        .arg(later)
                        .arg(id.to_string())
                        .query_async::<()>(&mut connection)
                        .await
                        .with_context(|| format!("putting off the turn at table {id}"))?;
                }
            }
        }
    }

    /// How long the current turn at the table `id` has left, unless no turn is timed there.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering.
    pub async fn turn_left(&self, id: TableId) -> anyhow::Result<Option<Duration>> {
        let mut connection = self.connection.clone();
        let (deadline, (seconds, microseconds)): (Option<u64>, (u64, u64)) = redis::pipe()
            .atomic()
            .zscore(TURNS_KEY, id.to_string())
            .cmd("TIME")
            .query_async(&mut connection)
            .await
            .with_context(|| format!("reading the time left at table {id}"))?;
        Ok(deadline.map(|deadline| time_left(deadline, seconds, microseconds)))
    }
}

/// How long until `deadline`, in microseconds of Valkey's time, when that time is `seconds` and
/// `microseconds`: none once it is past.
fn time_left(deadline: u64, seconds: u64, microseconds: u64) -> Duration {
    let now = Duration::from_secs(seconds) + Duration::from_micros(microseconds);
    Duration::from_micros(deadline).saturating_sub(now)
}
