# Backfill Ethereum USDC transfers in ClickHouse while Kafka keeps streaming

A writer saves a transfer for 70 USDC and crashes during the next 30. Can you retry the whole block and still get 100? What would a reader see between the two writes?

[Run the example](demo.py) with Python 3.13 and chDB, an embedded ClickHouse engine. It uses a temporary database and synthetic transfers. You can run it without a wallet, Kafka account or Docker.

```bash
git clone https://github.com/bitquery/ethereum-kafka-clickhouse-backfill.git
cd ethereum-kafka-clickhouse-backfill
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python demo.py
python -m unittest -v test_backfill
```

The historical group stays at 55 USDC across three loads. The live group first shows 70 USDC, even though the next block has arrived. The report holds at the last complete height. Two retries later the group contains **two transfers worth 100 USDC**.

## Trace the SQL

| File | What to look for |
|---|---|
| [Source](sql/source.sql) | Number each transfer within the original block before splitting a write. The height and number form the sorting key. FINAL applies the key before aggregation. |
| [Report](sql/report.sql) | The stored and live ranges meet at a single height. The live range starts one block later. |
| [Stage](sql/stage.sql) | Prepare the full closed range in a job's own staging table. |
| [Publish](sql/publish.sql) | Replace one partition after checking every group. |
| [Read](sql/read.sql) | Bind the last complete height. A newer partial block stays out of view. |
| [Parquet check](sql/sample.sql) | Optional check on the [Ethereum transfers sample](https://bitquery.io/datastore/datasets/ethereum-transfers). Save the file as `eth.parquet` in the ClickHouse server's user_files directory. |

[backfill.py](backfill.py) fills in the ranges and runs these statements. The first hex digit of each address stands in for a wallet list. The rule counts positive transfers from senders in the range 4 through b to receivers in the range 0 through 3. Use your own dated wallet list to classify deposits. All amounts use integer millionths of a USDC.

## Replay your own files

The optional [replay script](replay.py) reads a small, fixed set of saved files. It does not connect to a broker or change offsets. Keep private files outside the checkout.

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

For the guide's run, we used lake files through 26,634,820 and saved Kafka messages after that. Across 504 blocks, 46,952 transfers yielded 7,128 qualifying rows and 1,692 groups. We also checked those groups against Ethereum RPC logs separately. This repository includes no captured customer or broker data.

## Limits

This is a single-writer teaching example. It holds decoded blocks in memory and starts fresh on each run. It does not measure production throughput. A live service needs durable checkpoints, a trusted source for complete blocks and a way to coordinate writers during a swap. Check finality separately. After a reorg or a change in decode order, build a fresh release. Reusing a key with a different payload can silently change a total. The example rejects changes to a block it has already accepted.
