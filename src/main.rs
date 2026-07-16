use std::time::{Duration, Instant};

use clap::Parser;
use eyre::WrapErr;
use reqwest::Client;
use serde_json::Value;
use starknet_rust::core::types::ConfirmedBlockId;
use starknet_rust_tokio_tungstenite::{NewHeadsSubscription, NewHeadsUpdate, TungsteniteStream};

/// Measure the end-to-end latency of a block becoming available via
/// Pathfinder's JSON-RPC, relative to its appearance on the feeder
/// gateway.
///
/// For each sample: detect a new block B at the feeder gateway
/// (timestamp T0), then poll Pathfinder's `pre_confirmed` RPC until
/// it returns that same block B (timestamp T1). The sample latency is
/// `deltaT = T1 - T0`.
#[derive(Parser, Debug)]
#[command(about, long_about = None)]
struct Args {
    /// Feeder gateway base URL (the `get_preconfirmed_block` method is appended
    /// to this).
    #[arg(
        long,
        default_value = "https://feeder.alpha-sepolia.starknet.io/feeder_gateway"
    )]
    feeder_url: String,

    /// Pathfinder WebSocket endpoint.
    #[arg(long, default_value = "ws://127.0.0.1:9545/rpc/v0_10")]
    ws_url: String,

    /// Feeder gateway API key, sent as the `X-Throttling-Bypass` header.
    /// Mandatory: the feeder gateway rejects/throttles unauthenticated polling.
    #[arg(long)]
    api_key: String,

    /// Feeder poll period in milliseconds. Determines the granularity (and
    /// downward bias) of T0: the true appearance time of B lies within one
    /// poll period before detection, so keep this small relative to the
    /// latency being measured.
    #[arg(long, default_value_t = 50)]
    feeder_poll_period_ms: u64,

    /// RPC poll period in milliseconds. Determines the granularity of T1.
    #[arg(long, default_value_t = 25)]
    rpc_poll_period_ms: u64,

    /// Number of confirmed latency samples to collect. Skipped/timed-out blocks
    /// do not count towards this total.
    #[arg(long, default_value_t = 10)]
    samples: usize,

    /// Per-sample timeout in seconds. Backstop in case Pathfinder never serves
    /// the detected block (e.g. it was skipped).
    #[arg(long, default_value_t = 30)]
    sample_timeout_s: u64,
}

/// Outcome of measuring a single detected block.
enum Outcome {
    /// Pathfinder served block B; carries the measured latency.
    Sample(Duration),
    /// Pathfinder jumped to a higher height; B was skipped.
    Skipped(u64),
    /// Neither B nor a higher block appeared before the timeout.
    Timeout,
}

/// Poll the feeder gateway for the latest block number.
///
/// We always query with an empty `blockIdentifier`, which forces the gateway to
/// return a `Full` response that includes the top-level `block_number`.
/// Returns `Ok(None)` when the response unexpectedly lacks a block number.
async fn fetch_feeder_block_number(
    client: &Client,
    feeder_url: &str,
    api_key: &str,
) -> eyre::Result<Option<u64>> {
    let url = format!(
        "{}/get_block?blockNumber=latest&headerOnly=true",
        feeder_url.trim_end_matches('/')
    );
    let resp = client
        .get(&url)
        .header("X-Throttling-Bypass", api_key)
        .send()
        .await?;
    let json: Value = resp.json().await?;
    Ok(json.get("block_number").and_then(Value::as_u64))
}

async fn recv_rpc_block_number(subscription: &mut NewHeadsSubscription) -> eyre::Result<u64> {
    loop {
        match subscription.recv().await? {
            NewHeadsUpdate::NewHeader(block_header) => {
                return Ok(block_header.block_number);
            }
            NewHeadsUpdate::Reorg(reorg) => {
                println!("got reorg {:?}", reorg);
            }
        }
    }
}

/// Nearest-rank percentile over an ascending-sorted slice.
fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let n = sorted.len();
    debug_assert!(n > 0);
    let rank = ((p / 100.0) * n as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(n - 1);
    sorted[idx]
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

#[tokio::main]
async fn main() -> eyre::Result<()> {
    let args = Args::parse();

    let feeder_poll_period = Duration::from_millis(args.feeder_poll_period_ms);
    let rpc_poll_period = Duration::from_millis(args.rpc_poll_period_ms);
    let sample_timeout = Duration::from_secs(args.sample_timeout_s);

    let client = Client::new();
    let stream = TungsteniteStream::connect(&args.ws_url, Duration::from_secs(5))
        .await
        .context("WebSocket connection failed")?;

    println!("block-poke latency measurement");
    println!("  feeder url        : {}", args.feeder_url);
    println!("  ws url           : {}", args.ws_url);
    println!("  feeder poll period: {} ms", args.feeder_poll_period_ms);
    println!("  rpc poll period   : {} ms", args.rpc_poll_period_ms);
    println!("  samples requested : {}", args.samples);
    println!(
        "  T0 has a downward bias of up to one feeder poll period ({} ms).",
        args.feeder_poll_period_ms
    );
    println!();

    // Establish a baseline so the first detected transition is a genuinely new
    // block rather than whatever happens to be current at startup.
    let mut prev = loop {
        match fetch_feeder_block_number(&client, &args.feeder_url, &args.api_key).await {
            Ok(Some(n)) => break n,
            Ok(None) => eprintln!("feeder returned no block_number; retrying"),
            Err(e) => eprintln!("feeder poll failed: {e}; retrying"),
        }
        tokio::time::sleep(feeder_poll_period).await;
    };
    println!("baseline block at feeder: {prev}");

    let mut subscription = stream.subscribe_new_heads(ConfirmedBlockId::Latest)
        .await
        .context("WebSocket subscription failed")?;

    let mut samples: Vec<Duration> = Vec::new();
    let mut misses = 0usize;

    while samples.len() < args.samples {
        // 1. Wait for a new block B to appear at the feeder gateway; stamp T0.
        let (b, t0) = loop {
            tokio::time::sleep(feeder_poll_period).await;
            match fetch_feeder_block_number(&client, &args.feeder_url, &args.api_key).await {
                Ok(Some(n)) if n > prev => break (n, Instant::now()),
                Ok(_) => {}
                Err(e) => eprintln!("feeder poll failed: {e}; retrying"),
            }
        };

        // 2. Poll Pathfinder until it serves B (T1), skips past it, or times out.
        let deadline = Instant::now() + sample_timeout;
        let outcome = loop {
            match recv_rpc_block_number(&mut subscription).await {
                Ok(r) if r == b => break Outcome::Sample(t0.elapsed()),
                Ok(r) if r > b => break Outcome::Skipped(r),
                // r < b (not served yet): keep polling.
                Ok(_) => {}
                Err(e) => eprintln!("rpc poll failed: {e}; retrying"),
            }
            if Instant::now() >= deadline {
                break Outcome::Timeout;
            }
            tokio::time::sleep(rpc_poll_period).await;
        };

        // 3. Record the outcome and resync the baseline.
        match outcome {
            Outcome::Sample(dt) => {
                println!(
                    "sample {:>3}/{}: block {b}  deltaT = {:.3} ms",
                    samples.len() + 1,
                    args.samples,
                    ms(dt)
                );
                samples.push(dt);
                prev = b;
            }
            Outcome::Skipped(r) => {
                println!("           block {b}  MISS (skipped; Pathfinder jumped to {r})");
                misses += 1;
                prev = r;
            }
            Outcome::Timeout => {
                println!(
                    "           block {b}  MISS (timeout after {} s)",
                    args.sample_timeout_s
                );
                misses += 1;
                prev = b;
            }
        }
    }

    // Summary.
    println!();
    println!("collected {} samples ({} misses)", samples.len(), misses);
    // println!("all samples (ms):");
    // for (i, d) in samples.iter().enumerate() {
    //     println!("  {:>3}: {:.3}", i + 1, ms(*d));
    // }

    let mut sorted = samples.clone();
    sorted.sort();

    println!("all samples, sorted (ms):");
    for (i, d) in sorted.iter().enumerate() {
        println!("  {:>3}: {:.3}", i + 1, ms(*d));
    }

    println!();
    println!("latency (ms):");
    println!("  min : {:.3}", ms(sorted[0]));
    println!("  p50 : {:.3}", ms(percentile(&sorted, 50.0)));
    println!("  p90 : {:.3}", ms(percentile(&sorted, 90.0)));
    println!("  p95 : {:.3}", ms(percentile(&sorted, 95.0)));
    println!("  p99 : {:.3}", ms(percentile(&sorted, 99.0)));
    println!("  max : {:.3}", ms(sorted[sorted.len() - 1]));

    Ok(())
}
