"""Run python demo.py. No credentials or remote writes."""

from backfill import CUTOFF, UNIT, Block, Report, Transfer


def transfer(value):
    return Transfer(
        bytes(32), bytes.fromhex("4" * 40), bytes.fromhex("1" * 40), value * UNIT
    )


def run():
    db = Report()
    try:
        a = CUTOFF - 6
        earlier = Block(a, 1, "test", (transfer(55),))
        db.write(earlier)
        for h in range(a + 1, CUTOFF + 1):
            db.write(Block(h, 1, "test", ()))
        for _ in range(3):
            db.rebuild(a)
        if db.read(CUTOFF) != [(a, "1", 1, 55 * UNIT)]:
            raise AssertionError("Historical replay changed the total")
        print("Closed range after three loads: 55 USDC")
        h = CUTOFF + 1
        live = Block(h, 2, "test", (transfer(70), transfer(30)))
        db.write(live, stop=1)
        db.write(Block(h + 1, 3, "test", (transfer(10),)))
        safe = db.last_complete(a, h + 1)
        if safe != CUTOFF or db.read(safe) != [(a, "1", 1, 55 * UNIT)]:
            raise AssertionError("Partial block escaped")
        print(
            f"At the newest height a reader sees {db.read(h + 1)[1][-1] // UNIT} USDC in the incomplete block."
        )
        print(f"Hold the report at block {safe} until both rows arrive.")
        for _ in range(3):
            db.write(live, start=1)
        safe = db.last_complete(a, h + 1)
        if safe != h + 1 or db.read(safe) != [
            (a, "1", 1, 55 * UNIT),
            (h, "1", 2, 100 * UNIT),
            (h + 1, "1", 1, 10 * UNIT),
        ]:
            raise AssertionError("Incorrect total after retry")
        print(f"Block {h} after two retries: 2 transfers, 100 USDC")
    finally:
        db.close()


if __name__ == "__main__":
    run()
