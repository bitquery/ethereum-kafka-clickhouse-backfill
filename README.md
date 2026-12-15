# ClickHouse backfill and Kafka replay for Ethereum USDC

A Kafka consumer writes a 70 USDC transfer to ClickHouse, then crashes before it writes the next 30 USDC. The next Ethereum block arrives. Should a dashboard show 70 USDC for the first block?

**Keep the dashboard at the last complete block.** Once the missing 30 USDC lands, the report shows **100 USDC** for that block. Two retries leave the total unchanged.

Run the Python example below or [replay saved Kafka messages and Bitquery Data Lake files](#replay-saved-kafka-messages-and-bitquery-data-lake-files). For the production design, read [How to backfill a ClickHouse table while Kafka keeps streaming](https://bitquery.io/blog/clickhouse-backfill-kafka).

## Run the Python demo with chDB

[demo.py](demo.py) uses synthetic transfers and a temporary ClickHouse database through [chDB](https://github.com/chdb-io/chdb). You need Python 3.13. You can run it without Docker, a Kafka broker or a wallet.

```bash
git clone https://github.com/bitquery/ethereum-kafka-clickhouse-backfill.git
cd ethereum-kafka-clickhouse-backfill
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python demo.py
python -m unittest -v test_backfill
```

Look for these lines in the output.

```text
Hold the report at block 26634997 until both rows arrive.
Block 26634998 after two retries: 2 transfers, 100 USDC
```

The demo also rebuilds the historical partition three times. Its total stays at 55 USDC.

## How does ClickHouse deduplication handle Kafka retries?

[Report.write](backfill.py) numbers each transfer **before** it splits a block into writes. The [ReplacingMergeTree table](sql/source.sql) uses the block height and the transfer’s position as its sorting key, `(h, row_no)`. The query uses `FINAL` to count each key once before it sums the amounts. You can read the total without waiting for ClickHouse to merge data on disk.

What if someone sends 30 USDC twice to the same wallet? Two transfers in the original block have different positions, so both count. A retry keeps the same position. [Run the test](test_backfill.py) to see the difference.

```bash
python -m unittest -v test_backfill.TestBackfill.test_real_identical_rows
```

Deduplication can’t tell you that a row is missing. [Report.last_complete](backfill.py) compares the stored rows with each original block in order. It stops at the first gap, even if a later block has arrived.

## Where does the ClickHouse backfill stop?

The [report view](sql/report.sql) reads precomputed totals through block 26,634,997. It reads newer blocks from the source table. The cutoff stays fixed during the demo. The last complete block advances as the missing rows arrive.

| SQL | What to check |
|---|---|
| [Stage the backfill](sql/stage.sql) | Build one partition in a staging table. Python checks each wallet group against the input before publishing. |
| [Replace the partition](sql/publish.sql) | `REPLACE PARTITION` swaps in the verified totals. If no rows qualify, the code drops the old partition. |
| [Read the report](sql/read.sql) | Bind `last_complete` to keep partial blocks out of the result. |
| [Check a Parquet sample](sql/sample.sql) | For a separate SQL check, save the [Ethereum transfers sample](https://bitquery.io/datastore/datasets/ethereum-transfers) as `eth.parquet` in the ClickHouse server’s `user_files` directory. |

[backfill.py](backfill.py) uses the first hex digit of each address as a stand-in for a wallet list. It counts positive transfers when the sender starts with `4` through `b` and the receiver starts with `0` through `3`. Use your own dated wallet list to classify deposits. All amounts use integer millionths of a USDC.

## Replay saved Kafka messages and Bitquery Data Lake files

The optional [replay script](replay.py) reads a small, fixed set of saved files. It never connects to a broker or changes offsets. For live capture, see [Bitquery Kafka setup and offset management](https://docs.bitquery.io/docs/streams/kafka-operations/). Keep private files outside the checkout.

1. Save one [Bitquery Data Lake](https://docs.bitquery.io/docs/data-lake/) Ethereum BlockMessage per historical height as `HEIGHT.lz4`. Use LZ4 frame compression.
2. For newer heights, save the original Protobuf payload from [eth.tokens.proto](https://docs.bitquery.io/docs/streams/protobuf/chains/EVM-protobuf/) as `HEIGHT.pb`. Each file must contain a full TokenBlockMessage. Keep the topic, partition and offset with the original capture.
3. Create `manifest.csv` beside the files. Use one row per height, in ascending order. Include blocks with zero matching rows. Pick exactly one source per height. The column names must match this header.

```csv
height,source,block_hash,sha256,usdc_rows
```

Use `lake` or `kafka` for source. Get the lowercase 0x-prefixed block hash from an independent finalized chain reference. Pin the lowercase SHA-256 digest of the exact file bytes and the count of successful USDC transfers before the wallet filter. Check the manifest before you run the replay. A digest computed from a bad file will still match that file.

```bash
python -m pip install -r requirements-replay.txt
python -m unittest -v
python replay.py /path/to/inputs 26634501 26634997 26635004
```

Replace those three heights with your first block, last block to precompute and last block to read. Start at a height ending in 1 because the example uses ten-block partitions. The source can change at a different height from the report cutoff. The replay checks chain ID, heights, hashes, parent links within the range and row counts. Each of three passes compares ClickHouse with an independent Python sum over the decoded rows. The tests build both Protobuf types locally, so you can exercise both decoders without private files.

## Results from 504 Ethereum blocks

We used Bitquery Data Lake files through block 26,634,820 and saved Kafka messages for the rest. Across 504 blocks, 46,952 transfers yielded 7,128 qualifying rows and 1,692 groups. We checked each group against Ethereum RPC logs in a separate step. This repository includes no captured customer or broker data.

## What changes in production?

This is a single-writer teaching example. It holds decoded blocks in memory and starts fresh on each run. It does not measure production throughput. A live service needs durable checkpoints, a trusted source for complete blocks and a way to coordinate writers during a swap. Check finality separately. After a reorg or a change in decode order, build a fresh release. Reusing a key with a different payload can silently change a total. The example rejects changes to a block it has already accepted.
