# block-poke

This is a testing utility measuring latency of preconfirmed blocks. It
polls feeder gateway, getting new block numbers from it, and times how
long it takes for them to appear in response to
`starknet_getBlockWithTxHashes`. See inline comments in `src/main.rs`
for more details about the measurements and their configuration, or
just run it with `cargo`.
