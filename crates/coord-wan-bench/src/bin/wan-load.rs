//! Open-loop load from one region, for the comparison with QuePaxa: `kv-bench`'s Poisson
//! arrivals and its samples (`due_us,done_us,outcome`), over TupleSky's native client.
//! Every request is timed from when it was due.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use clap::Parser;
use coord_harness::domain::Provisioned;
use coord_harness::issuer::Minter;
use coord_types::ids::NamespaceId;
use coord_wan_bench::caller::{Answer, Caller};
use coord_wan_bench::workload::{Mix, Workload};
use rand_core::{Rng, SeedableRng};

#[derive(Parser)]
struct Cli {
    #[arg(long)]
    dir: PathBuf,
    /// The voter whose frontend every request goes to, from zero.
    #[arg(long)]
    voter: usize,
    #[arg(long)]
    rate: f64,
    #[arg(long)]
    secs: f64,
    /// Sessions, each with one request out at a time: more than are ever out.
    #[arg(long, default_value_t = 32)]
    callers: u16,
    /// The first session's number, which no other generator may use.
    #[arg(long)]
    instance: u16,
    #[arg(long, default_value_t = 0.0)]
    gets: f64,
    #[arg(long, default_value_t = 256)]
    value_bytes: usize,
    #[arg(long)]
    seed: u64,
    #[arg(long)]
    start_at: u64,
    #[arg(long)]
    samples: PathBuf,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let provisioned = Provisioned::read(&cli.dir)?;
    let minter = Minter::of(&provisioned)?;
    let mut namespace = [0u8; 16];
    for (i, byte) in namespace.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&provisioned.namespace[i * 2..i * 2 + 2], 16)?;
    }
    let reads = (cli.gets * 1000.0) as u32;
    let mix = Mix::parse(&format!("put={},get={reads}", 1000 - reads))?;
    let workload = Workload {
        namespace: NamespaceId(namespace),
        keyspace: 1_000_000,
        hot_keys: 1,
        value_bytes: cli.value_bytes,
        transaction_keys: 1,
        scan_limit: 1,
        mix,
    };
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<(Instant, _)>();
    let rx = Arc::new(tokio::sync::Mutex::new(rx));
    let samples = Arc::new(Mutex::new(String::from("due_us,done_us,outcome\n")));
    let mut callers = Vec::new();
    let shared = Arc::new((cli.dir.clone(), provisioned, minter));
    // Sixteen at a time: a session takes a few round trips to bind.
    for batch in (0..cli.callers).collect::<Vec<_>>().chunks(16) {
        let mut binding = tokio::task::JoinSet::new();
        for i in batch {
            let (shared, voter, instance) = (Arc::clone(&shared), cli.voter, cli.instance + i);
            binding.spawn(async move {
                Caller::connect(&shared.0, &shared.1, &shared.2, voter, instance).await
            });
        }
        while let Some(caller) = binding.join_next().await {
            let mut caller = caller??;
            caller.abandon_unknown_outcomes();
            callers.push(caller);
        }
    }
    let ahead = (UNIX_EPOCH + Duration::from_millis(cli.start_at))
        .duration_since(std::time::SystemTime::now())
        .map_err(|_| "the sessions were not ready by --start-at")?;
    let start = Instant::now() + ahead;
    let mut workers = Vec::new();
    for mut caller in callers {
        let (rx, samples) = (Arc::clone(&rx), Arc::clone(&samples));
        workers.push(tokio::spawn(async move {
            loop {
                let Some((due, request)) = rx.lock().await.recv().await else {
                    break;
                };
                let answer = caller.ask(&request, Duration::from_secs(8)).await;
                let done = start.elapsed().as_micros();
                let outcome = match answer {
                    Answer::Established => "Ok".to_owned(),
                    Answer::Unknown => "Unanswered".to_owned(),
                    Answer::Refused(why) => format!("Error {why}"),
                };
                let line = format!("{},{done},{outcome}\n", (due - start).as_micros());
                samples.lock().expect("samples").push_str(&line);
            }
        }));
    }
    let mut rng = rand_chacha::ChaCha12Rng::seed_from_u64(cli.seed);
    let mut at = 0.0;
    loop {
        let unit = (rng.next_u64() >> 11) as f64 / (1u64 << 53) as f64;
        at += -(1.0 - unit).ln() / cli.rate;
        if at >= cli.secs {
            break;
        }
        let due = start + Duration::from_secs_f64(at);
        let (_, request) = workload.next(&mut rng);
        tokio::time::sleep_until(due.into()).await;
        tx.send((due, request))?;
    }
    drop(tx);
    for worker in workers {
        worker.await?;
    }
    std::fs::write(&cli.samples, samples.lock().expect("samples").as_str())?;
    Ok(())
}
