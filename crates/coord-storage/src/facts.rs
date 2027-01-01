//! THROWAWAY: is a plan whole again from facts and its command?
use coord_core::effect::{BarrierId, StoreUpdate};
use coord_state::{ApplyPlan, KineKv, KvEntry, KvEvent, KvEventKind, Mutation, Outcome, Response};
use coord_store_api::engine::{Direction, OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use coord_core::BootId;
use coord_types::ids::{KvRevision, NamespaceId};
use coord_types::logical_v1::{BranchOp, CanonicalOperation};
use std::io::Write as _;
use std::num::NonZeroU32;
use std::ops::Bound;

use crate::codecs;
use crate::retry::RetryBinding;

#[derive(serde::Serialize, Clone, Debug)]
enum Answer { Bytes(Vec<u8>), Kine { write: u8 } }
#[derive(serde::Serialize, Clone, Debug)]
struct WriteFact { put: u8, create: KvRevision, version: u64, replaces: Option<KvRevision> }
#[derive(serde::Serialize, Clone, Debug)]
struct Facts { command: [u8; 32], retires: Option<(u64, u64, u32)>, answer: Answer, writes: Vec<WriteFact>, check: [u8; 8] }

/// The command's puts: key, value, Kine's TTL.
fn puts(op: &CanonicalOperation) -> Vec<(&[u8], &[u8], u32)> {
    match op {
        CanonicalOperation::Put(p) => vec![(&p.key, &p.value, 0)],
        CanonicalOperation::Txn(t) => t.success.iter().chain(&t.failure).filter_map(|b| match b {
            BranchOp::Put(p) => Some((&p.key[..], &p.value[..], 0)),
            _ => None,
        }).collect(),
        CanonicalOperation::KineCreate(c) => vec![(&c.key, &c.value, c.ttl_seconds)],
        CanonicalOperation::KineUpdate(u) => vec![(&u.key, &u.value, u.ttl_seconds)],
        _ => Vec::new(),
    }
}

fn facts_of(plan: &ApplyPlan, op: &CanonicalOperation) -> Result<Facts, &'static str> {
    let puts = puts(op);
    if plan.mutations.len() != plan.events.len() { return Err("other mutations"); }
    if plan.events.len() > 32 { return Err("over 32 writes"); }
    if plan.events.is_empty() && plan.revision.is_some() { return Err("revision without events"); }
    let mut writes: Vec<WriteFact> = Vec::new();
    for (i, (m, e)) in plan.mutations.iter().zip(&plan.events).enumerate() {
        let Mutation::Write { key, entry } = m else { return Err("other mutations"); };
        if entry.lease.is_some() || entry.lease_generation.is_some() { return Err("lease"); }
        if e.prev.as_ref().is_some_and(|p| p.lease.is_some() || p.lease_generation.is_some()) { return Err("lease before"); }
        if e.kind != KvEventKind::Put || e.key != *key || e.entry.as_ref() != Some(entry) { return Err("event differs"); }
        if Some(entry.mod_revision) != plan.revision { return Err("revision differs"); }
        if plan.events[..i].iter().any(|b| b.key == *key) { return Err("one key twice"); }
        let Some(put) = puts.iter().position(|(k, v, _)| *k == key.as_slice() && *v == entry.value.as_slice()) else { return Err("no such put"); };
        writes.push(WriteFact { put: put as u8, create: entry.create_revision, version: entry.version, replaces: e.prev.as_ref().map(|p| p.mod_revision) });
    }
    let bytes = postcard::to_allocvec(&plan.response).map_err(|_| "response")?;
    let answer = match (&plan.response.outcome, &plan.events[..]) {
        (Outcome::KineUpdated { updated: true, current: Some(kv) }, [e])
            if Some(kv) == e.entry.as_ref().map(|n| KineKv::project(&e.key, n, puts[writes[0].put as usize].2)).as_ref()
                && Some(plan.response.revision) == plan.revision => Answer::Kine { write: 0 },
        _ if bytes.len() <= 256 => Answer::Bytes(bytes),
        _ => return Err("response over 256"),
    };
    Ok(Facts { command: [0; 32], retires: Some((1, 1, 1024)), answer, writes, check: [0; 8] })
}

fn plan_of(facts: &Facts, op: &CanonicalOperation, at: &ApplyPlan, mut replaced: impl FnMut(&[u8], KvRevision) -> Option<KvEntry>) -> Result<ApplyPlan, &'static str> {
    // Of `at`, only what a record has beside its rows today.
    let (base, position, revision) = (at.base, at.position, at.revision);
    let puts = puts(op);
    let mut mutations = Vec::new();
    let mut events = Vec::new();
    for w in &facts.writes {
        let (key, value, _) = puts.get(w.put as usize).copied().ok_or("no put")?;
        let entry = KvEntry { value: value.to_vec(), create_revision: w.create, mod_revision: revision.ok_or("no revision")?, version: w.version, lease: None, lease_generation: None };
        let prev = match w.replaces { Some(r) => Some(replaced(key, r).ok_or("replaced version missing")?), None => None };
        mutations.push(Mutation::Write { key: key.to_vec(), entry: entry.clone() });
        events.push(KvEvent { kind: KvEventKind::Put, key: key.to_vec(), entry: Some(entry), prev });
    }
    let response = match &facts.answer {
        Answer::Bytes(b) => postcard::from_bytes(b).map_err(|_| "answer")?,
        Answer::Kine { write } => {
            let w = &facts.writes[*write as usize];
            let e = &events[*write as usize];
            Response { revision: revision.ok_or("no revision")?, outcome: Outcome::KineUpdated { updated: true, current: Some(KineKv::project(&e.key, e.entry.as_ref().unwrap(), puts[w.put as usize].2)) } }
        }
    };
    Ok(ApplyPlan { base, position, revision, mutations, events, response })
}

fn say(line: &str) {
    static OUT: std::sync::OnceLock<Option<std::sync::Mutex<std::fs::File>>> = std::sync::OnceLock::new();
    let out = OUT.get_or_init(|| std::env::var("FACTS_OUT").ok().map(|p| std::sync::Mutex::new(
        std::fs::OpenOptions::new().append(true).create(true).open(format!("{p}/{}", std::process::id())).unwrap())));
    if let Some(f) = out { let _ = f.lock().unwrap().write_all(line.as_bytes()); }
}

pub(crate) fn other() { say("rows internal\n"); }

pub(crate) fn check<V: OrderedRead>(view: &V, namespace: NamespaceId, op: &CanonicalOperation, plan: &ApplyPlan, binding: &RetryBinding) {
    let name = format!("{op:?}"); let name = name.split(|c: char| !c.is_alphanumeric()).next().unwrap_or("").to_string();
    let facts = match facts_of(plan, op) { Ok(f) => f, Err(why) => return say(&format!("rows {name}: {why}\n")) };
    let rebuilt = plan_of(&facts, op, plan, |key, revision| {
        let page = view.scan_page(Collection::EventsV1.id(), &ScanRequest {
            lower: Bound::Included(codecs::event_key(revision, 0)), upper: Bound::Included(codecs::event_key(revision, u32::MAX)),
            direction: Direction::Forward, resume_after: None, max_rows: NonZeroU32::new(4096).unwrap(), max_bytes: NonZeroU32::new(64 << 20).unwrap() }).ok()?;
        page.rows.iter().filter_map(|r| codecs::decode_event(&r.value).ok()).find(|e| e.namespace == namespace && e.key == key).and_then(|e| e.entry)
    });
    let barrier = BarrierId { node_generation: coord_types::ReplicaIncarnation::new(1).unwrap(), boot_id: BootId(Default::default()), sequence: 1 };
    let rows = |p: &ApplyPlan| -> Vec<StoreUpdate> { crate::materialize::plan_to_batch(barrier, namespace, p, Some(binding)).unwrap().updates };
    match rebuilt {
        Ok(p) if p == *plan && rows(&p) == rows(plan) => {
            let size: usize = rows(plan).iter().map(|u| u.key.len() + u.value.as_ref().map_or(0, Vec::len)).sum();
            say(&format!("facts {name} {} {size}\n", postcard::to_allocvec(&facts).unwrap().len()));
        }
        Ok(p) => { say(&format!("DIFFERS {name}\n")); panic!("FACTS DIFFER {op:?}\n{plan:?}\n{p:?}") }
        Err(why) => { say(&format!("MISSING {name}: {why}\n")); panic!("FACTS {why}: {op:?}\n{plan:?}") }
    }
}
