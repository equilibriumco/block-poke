use std::fmt;
use std::time::{Duration, Instant};

use clap::Parser;
use reqwest::Client;
use serde_json::Value;

#[derive(clap::ValueEnum, Debug, Clone, Copy)]
pub enum RpcMethodName {
    WithTxHashes,
    WithTxs,
    WithReceipts,
}

/// Measure the end-to-end latency of a pre-confirmed block becoming available
/// via Pathfinder's JSON-RPC, relative to its appearance on the feeder gateway.
///
/// For each sample: detect a new pre-confirmed block B at the feeder gateway
/// (timestamp T0), then poll Pathfinder's `pre_confirmed` RPC until it returns
/// that same block B (timestamp T1). The sample latency is `deltaT = T1 - T0`.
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

    /// Pathfinder JSON-RPC endpoint. Must be v0.10+ so the pre-confirmed reply
    /// carries `block_number`.
    #[arg(long, default_value = "http://127.0.0.1:9545/rpc/v0_10")]
    rpc_url: String,

    /// The JSON-RPC API to call. It should take a `block_id` argument
    /// and return some kind of a block object (of which this program
    /// uses only the `block_number` attribute).
    #[arg(long, default_value = "starknet_getBlockWithTxHashes", value_parser = parse_method_name)]
    rpc_method: RpcMethodName,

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

impl fmt::Display for RpcMethodName {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            RpcMethodName::WithTxHashes => write!(f, "starknet_getBlockWithTxHashes"),
            RpcMethodName::WithTxs => write!(f, "starknet_getBlockWithTxs"),
            RpcMethodName::WithReceipts => write!(f, "starknet_getBlockWithReceipts"),
        }
    }
}

fn parse_method_name(s: &str) -> Result<RpcMethodName, String> {
    match s {
        "starknet_getBlockWithTxHashes" => Ok(RpcMethodName::WithTxHashes),
        "starknet_getBlockWithTxs" => Ok(RpcMethodName::WithTxs),
        "starknet_getBlockWithReceipts" => Ok(RpcMethodName::WithReceipts),
        _ => Err("unknown name".to_string()),
    }
}

/// Poll the feeder gateway for the latest pre-confirmed block number.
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
        "{}/get_preconfirmed_block?blockNumber=latest&blockIdentifier=&knownTransactionCount=0",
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

/// Poll Pathfinder for the pre-confirmed block number via JSON-RPC.
/// Returns `Ok(None)` when the reply has no `result.block_number` (e.g. an
/// error response while syncing, or no pre-confirmed block yet).
async fn fetch_rpc_block_number(
    client: &Client,
    rpc_url: &str,
    rpc_method: RpcMethodName,
) -> eyre::Result<Option<u64>> {
    let req = serde_json::json!({
        "id": 1,
        "jsonrpc": "2.0",
        "method": rpc_method.to_string(),
        "params": ["pre_confirmed"]
    });
    let resp = client.post(rpc_url).json(&req).send().await?;
    let json: Value = resp.json().await?;
    Ok(json.pointer("/result/block_number").and_then(Value::as_u64))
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

    println!("block-poke pre-confirmed latency measurement");
    println!("  feeder url        : {}", args.feeder_url);
    println!("  rpc url           : {}", args.rpc_url);
    println!("  rpc method        : {}", args.rpc_method);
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
    println!("baseline pre-confirmed block at feeder: {prev}");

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
            match fetch_rpc_block_number(&client, &args.rpc_url, args.rpc_method).await {
                Ok(Some(r)) if r == b => break Outcome::Sample(t0.elapsed()),
                Ok(Some(r)) if r > b => break Outcome::Skipped(r),
                // r < b (not served yet) or no/err result: keep polling.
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
