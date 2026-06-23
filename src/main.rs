use std::time::{Duration, Instant};

#[tokio::main]
async fn main() -> eyre::Result<()> {
    let total_requests = 10;
    let sleep_time = Duration::from_secs(4);
    let req = serde_json::json!({
        "id": 1,
        "jsonrpc": "2.0",
        "method": "starknet_getBlockWithTxHashes",
        "params": ["pre_confirmed"]
    });

    let client = reqwest::Client::new();
    let mut success_count = 0;
    let mut times = Vec::new();
    for i in 0..total_requests {
        if i > 0 {
            tokio::time::sleep(sleep_time).await;
        }

        let instant = Instant::now();
        let result = client.post("http://127.0.0.1:9545/rpc/v0_10")
            .json(&req)
            .send()
            .await?;
        let elapsed = instant.elapsed();
        if result.status() == reqwest::StatusCode::OK {
            if let Ok(json_body) = result.json::<serde_json::Value>().await {
                if json_body.get("error").is_none() && json_body.get("result").is_some() {
                    success_count += 1;
                    times.push(elapsed);
                }
            }
        }
    }

    println!("got {success_count}/{total_requests} results");
    let l = times.len();
    if l > 0 {
        times.sort();
        let pos = l / 2;
        let middle = if l % 2 == 0 {
            (times[pos - 1] + times[pos]) / 2
        } else {
            times[pos]
        };

        println!("\tin {:?} - {:?} - {:?}", times[0], middle, times[l - 1]);
    }

    Ok(())
}
