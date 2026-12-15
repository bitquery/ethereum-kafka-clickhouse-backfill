"""Exercise both decoders with in-memory Protobuf fixtures. No private feeds."""

import csv
import hashlib
import tempfile
import unittest
from pathlib import Path

try:
    import lz4.frame
    from evm.block_message_pb2 import BlockMessage
    from evm.token_block_message_pb2 import TokenBlockMessage
except ModuleNotFoundError:
    raise unittest.SkipTest(
        "Install requirements-replay.txt for the optional decoder tests"
    ) from None

from replay import SIG, USDC, decode, lake_rows, replay


def header(msg, h):
    msg.Chain.ChainId = b"\x01"
    msg.Header.Number = bytes([h])
    msg.Header.Hash = bytes([h]) * 32
    msg.Header.ParentHash = bytes([h - 1]) * 32
    msg.Header.Time = h


class TestProtobuf(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        b = BlockMessage()
        header(b, 1)
        tx = b.Transactions.add()
        tx.TransactionHeader.Hash = b"a" * 32
        tx.Receipt.ReceiptHeader.Status = 1
        tx.Receipt.Logs.add().LogHeader.Address = b"0" * 20
        log = tx.Receipt.Logs.add()
        log.LogHeader.Address = USDC
        log.LogHeader.Data = (70000000).to_bytes(32, "big")
        for t in [SIG, bytes(12) + b"\x44" * 20, bytes(12) + b"\x11" * 20]:
            log.Topics.add().Hash = t
        self.assertEqual(next(lake_rows(b))[0], 1)
        k = TokenBlockMessage()
        header(k, 2)
        r = k.Transfers.add()
        r.Success = True
        r.Currency.SmartContract = USDC
        r.TransactionHeader.Hash = b"b" * 32
        r.Sender = b"\x44" * 20
        r.Receiver = b"\x11" * 20
        r.Amount = (30000000).to_bytes(32, "big")
        pairs = [
            (1, "lake", "lz4", lz4.frame.compress(b.SerializeToString())),
            (2, "kafka", "pb", k.SerializeToString()),
        ]
        self.entries = []
        with (self.folder / "manifest.csv").open("w", newline="") as f:
            w = csv.DictWriter(
                f, fieldnames=["height", "source", "block_hash", "sha256", "usdc_rows"]
            )
            w.writeheader()
            for h, source, suffix, data in pairs:
                (self.folder / f"{h}.{suffix}").write_bytes(data)
                e = {
                    "height": h,
                    "source": source,
                    "block_hash": "0x" + (bytes([h]) * 32).hex(),
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "usdc_rows": 1,
                }
                self.entries.append(e)
                w.writerow(e)

    def test_both_feeds(self):
        self.assertEqual(
            replay(self.folder, 1, 1, 2), [(1, "1", 1, 70000000), (2, "1", 1, 30000000)]
        )

    def test_bad_body(self):
        (self.folder / "2.pb").write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError, "Changed file"):
            decode(self.folder, self.entries[1], None)

    def test_wrong_parent(self):
        with self.assertRaisesRegex(ValueError, "Broken parent"):
            decode(self.folder, self.entries[1], bytes(32))

    def test_wrong_row_count(self):
        with self.assertRaisesRegex(ValueError, "Wrong USDC count"):
            decode(self.folder, dict(self.entries[0], usdc_rows=0), None)
