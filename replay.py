"""Replay a private directory of pinned Ethereum block files. No network access."""

import csv
import hashlib
import sys
from pathlib import Path

import lz4.frame
from evm.block_message_pb2 import BlockMessage
from evm.token_block_message_pb2 import TokenBlockMessage

from backfill import Block, Report, Transfer, totals

USDC = bytes.fromhex("a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48")
SIG = bytes.fromhex("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")


def lake_rows(block):
    position = 0
    for tx in block.Transactions:
        if tx.Receipt.ReceiptHeader.Status != 1:
            continue
        for log in tx.Receipt.Logs:
            index = position
            position += 1
            head = log.LogHeader
            if head.Removed or head.Address != USDC:
                continue
            if len(log.Topics) == 3 and log.Topics[0].Hash == SIG:
                if len(head.Data) != 32:
                    raise ValueError("Invalid transfer data")
                yield (
                    index,
                    Transfer(
                        tx.TransactionHeader.Hash,
                        log.Topics[1].Hash[-20:],
                        log.Topics[2].Hash[-20:],
                        int.from_bytes(head.Data, "big"),
                    ),
                )


def kafka_rows(block):
    for row in block.Transfers:
        if row.Success and row.Currency.SmartContract == USDC:
            yield Transfer(
                row.TransactionHeader.Hash,
                row.Sender,
                row.Receiver,
                int.from_bytes(row.Amount, "big"),
            )


def decode(path, entry, previous):
    h = int(entry["height"])
    source = entry["source"]
    suffix = {"lake": "lz4", "kafka": "pb"}[source]
    data = (path / f"{h}.{suffix}").read_bytes()
    if hashlib.sha256(data).hexdigest() != entry["sha256"]:
        raise ValueError(f"Changed file at {h}")
    if source == "lake":
        msg = BlockMessage.FromString(lz4.frame.decompress(data))
        rows = tuple(t for _, t in lake_rows(msg))
    else:
        msg = TokenBlockMessage.FromString(data)
        rows = tuple(kafka_rows(msg))
    if (
        int.from_bytes(msg.Chain.ChainId, "big") != 1
        or int.from_bytes(msg.Header.Number, "big") != h
    ):
        raise ValueError(f"Wrong chain or height at {h}")
    if (
        len(msg.Header.Hash) != 32
        or "0x" + msg.Header.Hash.hex() != entry["block_hash"]
    ):
        raise ValueError(f"Unexpected hash at {h}")
    if previous is not None and msg.Header.ParentHash != previous:
        raise ValueError(f"Broken parent link at {h}")
    if len(rows) != int(entry["usdc_rows"]):
        raise ValueError(f"Wrong USDC count at {h}")
    return Block(h, msg.Header.Time, source, rows), msg.Header.Hash


def replay(path, first, cutoff, last):
    if not (0 < first <= cutoff < last) or first % 10 != 1:
        raise ValueError("Start on a partition boundary and include a live range")
    with (path / "manifest.csv").open(newline="") as f:
        entries = list(csv.DictReader(f))
    if len(entries) != last - first + 1:
        raise ValueError("Wrong number of heights")
    blocks = []
    prev = None
    for h, e in enumerate(entries, first):
        if int(e["height"]) != h:
            raise ValueError(f"Expected one record for height {h}")
        block, prev = decode(path, e, prev)
        blocks.append(block)
    expected = totals(blocks)
    db = Report(cutoff)
    try:
        for i in range(3):
            for block in reversed(blocks):
                db.write(block)
            if db.last_complete(first, last) != last:
                raise ValueError("Incomplete source")
            for h in range(first, cutoff + 1, 10):
                db.rebuild(h)
            actual = db.read(last)
            if actual != expected:
                raise ValueError("Report differs from decoded rows")
            print(
                f"Pass {i + 1}: {len(blocks)} blocks, {sum(len(b.transfers) for b in blocks)} transfers, {len(actual)} groups, {sum(r[2] for r in actual)} qualifying transfers"
            )
        return actual
    finally:
        db.close()


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit("Usage: python replay.py DIRECTORY FIRST REPORT_CUTOFF LAST")
    replay(Path(sys.argv[1]), *map(int, sys.argv[2:]))
