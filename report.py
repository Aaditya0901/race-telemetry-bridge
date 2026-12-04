"""Report edge delivery and gaps in a received JSONL stream."""
import argparse
import json
import sqlite3
from collections import Counter


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", default="edge.sqlite3")
    p.add_argument("--received", default="received.jsonl")
    args = p.parse_args()
    db = sqlite3.connect(args.db)
    generated = [r[0] for r in db.execute("SELECT seq FROM readings ORDER BY seq")]
    pending = [r[0] for r in db.execute("SELECT seq FROM readings WHERE sent=0 ORDER BY seq")]
    received = []
    try:
        with open(args.received, encoding="utf-8") as stream:
            for line in stream:
                received.append(json.loads(line)["payload"]["seq"])
    except FileNotFoundError:
        pass
    counts = Counter(received)
    print(json.dumps({
        "generated": len(generated), "received_unique": len(counts),
        "edge_pending": pending,
        "missing_from_local_receiver": sorted(set(generated) - set(received)),
        "duplicate_sequences": sorted(s for s, n in counts.items() if n > 1),
    }, indent=2))
    db.close()


if __name__ == "__main__":
    main()
