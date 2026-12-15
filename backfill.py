"""A single-writer example for one immutable Ethereum input per height."""

from dataclasses import dataclass
from pathlib import Path

from chdb import session

SQL = Path(__file__).parent / "sql"
CUTOFF = 26634997
UNIT = 10**6


def sql(name):
    return (SQL / f"{name}.sql").read_text().strip()


@dataclass(frozen=True)
class Transfer:
    tx: bytes
    sender: bytes
    receiver: bytes
    amount: int

    def __post_init__(self):
        if (
            not all(
                isinstance(v, bytes) and len(v) == n
                for v, n in ((self.tx, 32), (self.sender, 20), (self.receiver, 20))
            )
            or type(self.amount) is not int
            or not 0 <= self.amount < 2**256
        ):
            raise ValueError("Invalid transfer")


@dataclass(frozen=True)
class Block:
    height: int
    timestamp: int
    source: str
    transfers: tuple[Transfer, ...]

    def __post_init__(self):
        if (
            self.source not in ("lake", "kafka", "test")
            or not all(
                type(x) is int and 0 <= x < 2**64 for x in (self.height, self.timestamp)
            )
            or not isinstance(self.transfers, tuple)
            or not all(isinstance(t, Transfer) for t in self.transfers)
        ):
            raise ValueError("Invalid block")


def totals(blocks):
    """Compute an independent answer in integer micro-USDC for the test wallet rule."""
    groups = {}
    for b in blocks:
        for t in b.transfers:
            group = t.receiver[0] >> 4
            if t.amount and group < 4 and 4 <= t.sender[0] >> 4 <= 11:
                key = b.height, str(group)
                n, v = groups.get(key, (0, 0))
                groups[key] = n + 1, v + t.amount
    return sorted((*key, *value) for key, value in groups.items())


class Report:
    """Temporary tables. A new instance starts a new release."""

    def __init__(self, cutoff=CUTOFF):
        if type(cutoff) is not int or not 0 < cutoff < 2**64:
            raise ValueError("Invalid cutoff")
        self.cutoff = cutoff
        self.db = session.Session()
        self.query(sql("source"))
        self.query(sql("report").replace(str(CUTOFF), str(cutoff)))
        self.inputs = {}

    def close(self):
        self.db.close()

    def query(self, statement, **params):
        return str(self.db.query(statement, "TabSeparated", params=params)).strip()

    def write(self, block, start=0, stop=None):
        """Split after numbering. Only retry slices of the same full block."""
        if self.inputs.setdefault(block.height, block) != block:
            raise ValueError("Input changed at a pinned height")
        values = []
        for j in range(len(block.transfers))[start:stop]:
            t = block.transfers[j]
            values.append(
                f"({block.height},{j},{block.timestamp},'{t.tx.hex()}','{t.sender.hex()}','{t.receiver.hex()}',{t.amount},'{block.source}')"
            )
        if values:
            self.query("INSERT INTO inflow_source VALUES " + ",".join(values))

    def last_complete(self, first, last):
        """Stop at the first missing input or mismatched row, even if later blocks exist."""
        if (
            type(first) is not int
            or type(last) is not int
            or not 0 < first <= last < 2**64
        ):
            raise ValueError("Invalid range")
        data = self.query(
            """SELECT h,row_no,sec,tx,s,r,u,src FROM inflow_source FINAL
             WHERE h BETWEEN {lo:UInt64} AND {hi:UInt64} ORDER BY h,row_no""",
            lo=first,
            hi=last,
        )
        actual = {}
        for line in data.splitlines():
            h, *fields = line.split("\t")
            actual.setdefault(int(h), []).append(fields)
        for h in range(first, last + 1):
            b = self.inputs.get(h)
            if b is None:
                return h - 1
            expected = [
                [
                    str(j),
                    str(b.timestamp),
                    t.tx.hex(),
                    t.sender.hex(),
                    t.receiver.hex(),
                    str(t.amount),
                    b.source,
                ]
                for j, t in enumerate(b.transfers)
            ]
            if actual.get(h, []) != expected:
                return h - 1
        return last

    @staticmethod
    def groups(text):
        return sorted(
            (int(h), g, int(n), int(v))
            for h, g, n, v in (line.split("\t") for line in text.splitlines())
        )

    def rebuild(self, first):
        """Replace a full closed partition after checking all its input and output."""
        if type(first) is not int or first % 10 != 1 or not 0 < first <= self.cutoff:
            raise ValueError("Start at the first height of a closed partition")
        end = min(first + 9, self.cutoff)
        if self.last_complete(first, end) != end:
            raise ValueError("Incomplete partition")
        self.query(
            sql("stage").replace("26634501", str(first)).replace("26634510", str(end))
        )
        expected = totals(self.inputs[h] for h in range(first, end + 1))
        if self.groups(self.query("SELECT * FROM inflow_stage")) != expected:
            raise ValueError("Staged groups differ from input")
        part = (first - 1) // 10
        if expected:
            self.query(sql("publish").replace("2663450", str(part)))
        else:
            self.query(f"ALTER TABLE inflow_closed DROP PARTITION {part}")

    def read(self, verified_height):
        """The caller pins the last complete height after checking closed partitions."""
        return self.groups(self.query(sql("read"), last_complete=verified_height))
