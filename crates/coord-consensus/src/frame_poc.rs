
//! THROWAWAY: the frame as the unit of decision, to bound what it saves
//! (batching rule 10.7, B2 and B3). Correct only without faults: no
//! recovery, no catch-up, no re-send reads what this keeps.
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU8, Ordering};

use coord_core::effect::{BarrierId, StoreUpdate};
use coord_store_api::registry::Collection;
use coord_types::ids::{ExecutionPosition, ReplicaId};
use coord_types::identity::{Digest32, HashDomain};
use coord_types::{CommandId, RetryKey};
use serde::{Deserialize, Serialize};

use crate::rows::PayloadRecordV1;

static MODE: AtomicU8 = AtomicU8::new(0);
static LAZY: AtomicU8 = AtomicU8::new(0);

/// 0: today's protocol. 1: a follower takes a frame whole and the leader
/// counts once a frame. 2: the leader proposes by frame too. `lazy`: how
/// many followers neither execute nor materialize frame commands.
pub fn set(mode: u8, lazy: u8) {
    MODE.store(mode, Ordering::Relaxed);
    LAZY.store(lazy, Ordering::Relaxed);
}
pub fn mode() -> u8 {
    MODE.load(Ordering::Relaxed)
}
/// Whether `me` is one of the lazy followers of `leader`.
pub fn is_lazy(me: ReplicaId, leader: ReplicaId, voters: &BTreeSet<ReplicaId>) -> bool {
    let n = usize::from(LAZY.load(Ordering::Relaxed));
    let from_last = voters
        .iter()
        .rev()
        .filter(|v| **v != leader)
        .position(|v| *v == me);
    from_last.is_some_and(|at| at < n)
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FrameEntry {
    pub command: CommandId,
    pub payload: PayloadRecordV1,
}

pub fn chained(before: &Digest32, bytes: &[u8]) -> Digest32 {
    HashDomain::FinalizedFrame.digest(&[before.0.as_slice(), bytes])
}

/// The one row a frame writes: its bytes, under the position its first
/// command executes at.
pub fn row(position: u64, bytes: Vec<u8>) -> StoreUpdate {
    StoreUpdate {
        collection: Collection::PayloadV1.id(),
        key: position.to_be_bytes().to_vec(),
        value: Some(bytes),
    }
}

/// The commands of the frames taken and not executed, in order.
#[derive(Debug, Default)]
pub struct Log {
    /// The sequence number and position of `queue`'s front.
    front: u64,
    position: u64,
    queue: VecDeque<FrameEntry>,
    in_flight: BTreeMap<BarrierId, u64>,
    /// Exclusive ends.
    durable: u64,
    committed: u64,
}

impl Log {
    pub fn at(seq: u64, position: u64) -> Self {
        Log {
            front: seq,
            position,
            durable: seq,
            committed: seq,
            ..Log::default()
        }
    }
    /// The next frame's first sequence number and position.
    pub fn next(&self) -> (u64, u64) {
        let held = self.queue.len() as u64;
        (self.front + held, self.position + held)
    }
    pub fn take(&mut self, entries: Vec<FrameEntry>, barrier: BarrierId) -> u64 {
        self.queue.extend(entries);
        let end = self.next().0;
        self.in_flight.insert(barrier, end);
        end
    }
    pub fn waits_on(&self, barrier: &BarrierId) -> bool {
        self.in_flight.contains_key(barrier)
    }
    /// `barrier`'s frame is durable: the prefix that is, exclusive.
    pub fn landed(&mut self, barrier: &BarrierId) -> u64 {
        let end = self.in_flight.remove(barrier);
        self.durable = match self.in_flight.values().next() {
            Some(_) => self.durable.max(end.unwrap_or(0)),
            None => self.next().0,
        };
        self.durable
    }
    /// Commits below `end`; the commands that newly are.
    pub fn commit(&mut self, end: u64) -> impl Iterator<Item = CommandId> + '_ {
        let from = self.committed;
        self.committed = from.max(end.min(self.next().0));
        let at = |seq: u64| usize::try_from(seq - self.front).unwrap_or(usize::MAX);
        self.queue
            .range(at(from.max(self.front))..at(self.committed.max(self.front)))
            .map(|e| e.command)
    }
    pub const fn durable(&self) -> u64 {
        self.durable
    }
    pub const fn committed(&self) -> u64 {
        self.committed
    }
    pub const fn front(&self) -> u64 {
        self.front
    }
    pub fn held(&self) -> usize {
        self.queue.len()
    }
    /// The next command to execute, where `executed` is this replica's
    /// execution frontier.
    pub fn ready(&self, executed: ExecutionPosition) -> Option<CommandId> {
        let due = self.front < self.committed.min(self.durable)
            && executed.get().checked_add(1) == Some(self.position);
        due.then(|| self.queue.front().map(|e| e.command)).flatten()
    }
    pub fn payload(&self, command: &CommandId) -> Option<&PayloadRecordV1> {
        self.queue
            .front()
            .filter(|e| e.command == *command)
            .map(|e| &e.payload)
    }
    pub fn executed(&mut self, command: &CommandId) -> Option<FrameEntry> {
        if self.queue.front()?.command != *command {
            return None;
        }
        self.front += 1;
        self.position += 1;
        self.queue.pop_front()
    }
    /// A lazy voter drops what is decided and durable.
    pub fn drop_decided(&mut self) {
        while self.front < self.committed.min(self.durable) && self.queue.pop_front().is_some() {
            self.front += 1;
            self.position += 1;
        }
    }
}

/// A follower's side.
#[derive(Debug, Default)]
pub struct Following {
    pub active: bool,
    pub lazy: bool,
    pub log: Log,
    pub digest: Digest32Or,
    /// Frames that came ahead of their turn, with their bytes.
    pub early: BTreeMap<u64, (u64, Digest32, Vec<FrameEntry>, Vec<u8>)>,
}

/// The leader's side.
#[derive(Debug, Default)]
pub struct Leading {
    pub active: bool,
    pub log: Log,
    pub digest: Digest32Or,
    pub open: Vec<FrameEntry>,
    pub open_bytes: usize,
    /// Mode 1: the open frame's proposals' batches, and what is proposed
    /// and not committed, in order.
    pub requires: Vec<BarrierId>,
    pub waiting: VecDeque<(u64, CommandId)>,
    /// Mode 1: the next frame's first sequence number, and its position.
    pub at: (u64, u64),
    /// Each follower's accepted prefix, exclusive.
    pub accepted: BTreeMap<ReplicaId, u64>,
    /// Mode 2: the retry keys held.
    pub bound: BTreeMap<RetryKey, CommandId>,
}

impl Leading {
    /// The prefix `slow` voters with the leader hold, exclusive, the
    /// leader's own aside.
    pub fn quorum(&self, slow: usize) -> u64 {
        let mut ends: Vec<u64> = self.accepted.values().copied().collect();
        ends.sort_unstable_by(|a, b| b.cmp(a));
        ends.get(slow.saturating_sub(2)).copied().unwrap_or(0)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Digest32Or(pub Digest32);
impl Default for Digest32Or {
    fn default() -> Self {
        Digest32Or(Digest32([0; 32]))
    }
}
