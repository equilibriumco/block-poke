use std::time::{Duration, Instant};

use clap::Parser;
use reqwest::Client;
use serde_json::Value;
use starknet_rust::{
    accounts::{Account, ExecutionEncoding, SingleOwnerAccount},
    core::{
        chain_id,
        types::{Call, Felt},
        utils::get_selector_from_name,
    },
    providers::{
        Url,
        jsonrpc::{HttpTransport, JsonRpcClient},
    },
    signers::{LocalWallet, SigningKey},
};
use tokio::time::timeout;

/// Measure the end-to-end latency of a freshly-created transaction
/// becoming available via Pathfinder's JSON-RPC, relative to its
/// appearance on the feeder gateway.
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

    /// Network call timeout in seconds.
    #[arg(long, default_value_t = 15)]
    network_timeout_s: u64,

    /// Address of the account creating testing Starknet
    /// transactions. Must be funded.
    #[arg(long)]
    test_account_address: String,

    /// Secret key of the account creating Starknet transactions.
    #[arg(long)]
    test_account_key: String,

    // Address of the contract invoked by testing Starknet
    // transactions.
    #[arg(long)]
    test_contract_address: String,

    // Name of the contract method invoked by Starknet transactions.
    #[arg(long)]
    test_contract_method: String,

    // Summarize the "upload" times, before transactions appear on gw.
    #[arg(long, default_value = "false")]
    sort_by_upload: bool,
}

/// Outcome of measuring a single detected block.
enum Outcome {
    /// Pathfinder served block B; carries the measured latencies.
    Sample(Duration, Duration),
    /// Pathfinder jumped to a higher height; B was skipped.
    Skipped(u64),
    /// Neither B nor a higher block appeared before the timeout.
    Timeout,
}

/// Create a testing transaction.
async fn add_invoke_tx(
    provider: &JsonRpcClient<HttpTransport>,
    network_timeout: Duration,
    test_account_address: &str,
    test_account_key: &str,
    test_contract_address: &str,
    test_contract_method: &str,
) -> eyre::Result<String> {
    let signer = LocalWallet::from(SigningKey::from_secret_scalar(Felt::from_hex(
        test_account_key,
    )?));
    let address = Felt::from_hex(test_account_address)?;
    let contract_address = Felt::from_hex(&test_contract_address)?;

    let account = SingleOwnerAccount::new(
        provider,
        signer,
        address,
        chain_id::SEPOLIA,
        ExecutionEncoding::New,
    );

    let result = timeout(
        network_timeout,
        account
            .execute_v3(vec![Call {
                to: contract_address,
                selector: get_selector_from_name(test_contract_method)?,
                calldata: vec![],
            }])
            .send(),
    )
    .await??;

    Ok(result.transaction_hash.to_hex_string())
}

/// Poll the feeder gateway for the expected transaction.
///
/// We always query with an empty `blockIdentifier`, which forces the
/// gateway to return a `Full` response that includes the top-level
/// `block_number`.  Returns `Ok(None)` when the response doesn't have
/// the transaction, or (unexpectedly) lacks a block number.
async fn fetch_feeder_block_number(
    client: &Client,
    feeder_url: &str,
    api_key: &str,
    network_timeout: Duration,
    tx_hash: &str,
) -> eyre::Result<Option<u64>> {
    let url = format!(
        "{}/get_preconfirmed_block?blockNumber=latest&blockIdentifier=&knownTransactionCount=0",
        feeder_url.trim_end_matches('/')
    );
    let resp = timeout(
        network_timeout,
        client
            .get(&url)
            .header("X-Throttling-Bypass", api_key)
            .send(),
    )
    .await??;
    let json: Value = resp.json().await?;
    let found = if let Some(Value::Array(transactions)) = json.get("transactions") {
        transactions.iter().any(|it| {
            if let Some(Value::String(hash)) = it.get("transaction_hash") {
                hash == tx_hash
            } else {
                false
            }
        })
    } else {
        false
    };
    let result = if found {
        json.get("block_number").and_then(Value::as_u64)
    } else {
        None
    };
    Ok(result)
}

/// Poll Pathfinder for the expected transaction.
///
/// Returns `Ok(None)` when the reply doesn't have the transaction, or
/// has no `result.block_number` (e.g. an error response while
/// syncing, or no pre-confirmed block yet).
async fn fetch_rpc_block_number(
    client: &Client,
    rpc_url: &str,
    network_timeout: Duration,
    tx_hash: &str,
) -> eyre::Result<Option<u64>> {
    let req = serde_json::json!({
        "id": 1,
        "jsonrpc": "2.0",
        "method": "starknet_getBlockWithTxHashes",
        "params": ["pre_confirmed"]
    });
    let resp = timeout(network_timeout, client.post(rpc_url).json(&req).send()).await??;
    let json: Value = resp.json().await?;
    let found = if let Some(Value::Array(transactions)) = json.pointer("/result/transactions") {
        transactions.iter().any(|it| {
            if let Value::String(hash) = it {
                hash == tx_hash
            } else {
                false
            }
        })
    } else {
        false
    };
    let result = if found {
        json.pointer("/result/block_number").and_then(Value::as_u64)
    } else {
        None
    };
    Ok(result)
}

/// Nearest-rank percentile over an ascending-sorted slice.
fn percentile(sorted: &[(Duration, Duration)], p: f64) -> (Duration, Duration) {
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
    let network_timeout = Duration::from_secs(args.network_timeout_s);

    let provider = JsonRpcClient::new(HttpTransport::new(Url::parse(&args.rpc_url)?));
    let client = Client::new();

    println!("block-poke known tx latency measurement");
    println!("  feeder url        : {}", args.feeder_url);
    println!("  rpc url           : {}", args.rpc_url);
    println!("  feeder poll period: {} ms", args.feeder_poll_period_ms);
    println!("  rpc poll period   : {} ms", args.rpc_poll_period_ms);
    println!("  samples requested : {}", args.samples);
    println!(
        "  T0 has a downward bias of up to one feeder poll period ({} ms).",
        args.feeder_poll_period_ms
    );
    println!();

    let mut samples: Vec<(Duration, Duration)> = Vec::new();
    let mut misses = 0usize;

    while samples.len() < args.samples {
        // 0. Create the test transaction.
        let tx_hash = add_invoke_tx(
            &provider,
            network_timeout,
            &args.test_account_address,
            &args.test_account_key,
            &args.test_contract_address,
            &args.test_contract_method,
        )
        .await?;
        let tgen = Instant::now();
        println!("waiting for {tx_hash}");

        // 1. Wait for a new block B to appear at the feeder gateway; stamp T0.
        let (b, t0) = loop {
            match fetch_feeder_block_number(
                &client,
                &args.feeder_url,
                &args.api_key,
                network_timeout,
                &tx_hash,
            )
            .await
            {
                Ok(Some(n)) => break (n, Instant::now()),
                Ok(_) => {}
                Err(e) => eprintln!("feeder poll failed: {e}; retrying"),
            }
            tokio::time::sleep(feeder_poll_period).await;
        };

        // 2. Poll Pathfinder until it serves B (T1), skips past it, or times out.
        let deadline = Instant::now() + sample_timeout;
        let outcome = loop {
            match fetch_rpc_block_number(&client, &args.rpc_url, network_timeout, &tx_hash).await {
                Ok(Some(r)) if r == b => break Outcome::Sample(t0 - tgen, t0.elapsed()),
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

        // 3. Record the outcome.
        match outcome {
            Outcome::Sample(ext, dt) => {
                println!(
                    "sample {:>3}/{}: block {b}  upload = {:.3} ms  deltaT = {:.3} ms",
                    samples.len() + 1,
                    args.samples,
                    ms(ext),
                    ms(dt)
                );
                samples.push((ext, dt));
            }
            Outcome::Skipped(r) => {
                println!("           block {b}  MISS (skipped; Pathfinder jumped to {r})");
                misses += 1;
            }
            Outcome::Timeout => {
                println!(
                    "           block {b}  MISS (timeout after {} s)",
                    args.sample_timeout_s
                );
                misses += 1;
            }
        }
    }

    // Summary.
    println!();
    println!("collected {} samples ({} misses)", samples.len(), misses);

    let mut sorted = samples.clone();
    let key_selector = if args.sort_by_upload {
        |p: &(Duration, Duration)| p.0
    } else {
        |p: &(Duration, Duration)| p.1
    };
    sorted.sort_by_key(key_selector);

    println!("all samples, sorted (ms):");
    for (i, d) in sorted.iter().enumerate() {
        println!("  {:>3}: {:.3} {:.3}", i + 1, ms(d.0), ms(d.1));
    }

    let percentile_formatter = |p| ms(key_selector(&percentile(&sorted, p)));
    println!();
    println!("latency (ms):");
    println!("  min : {:.3}", ms(key_selector(&sorted[0])));
    println!("  p50 : {:.3}", percentile_formatter(50.0));
    println!("  p90 : {:.3}", percentile_formatter(90.0));
    println!("  p95 : {:.3}", percentile_formatter(95.0));
    println!("  p99 : {:.3}", percentile_formatter(99.0));
    println!("  max : {:.3}", ms(key_selector(&sorted[sorted.len() - 1])));

    Ok(())
}
