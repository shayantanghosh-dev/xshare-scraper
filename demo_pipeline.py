"""Deterministic, offline fixture run. No credentials, network, or live scraping."""
import argparse
import json
from pathlib import Path
from types import SimpleNamespace

from utils.sync import prepare_records, sync_records

FIXTURE = Path(__file__).parent / "fixtures" / "opportunities.json"


class MemoryTable:
    def __init__(self):
        self.rows = {}

    def select(self, key):
        self.mode = "select"
        return self

    def in_(self, key, values):
        self.values = values
        return self

    def upsert(self, rows, on_conflict):
        self.mode = "upsert"
        self.pending, self.key = rows, on_conflict
        return self

    def execute(self):
        if self.mode == "select":
            return SimpleNamespace(data=[self.rows[v] for v in self.values if v in self.rows])
        for row in self.pending:
            self.rows[row[self.key]] = row
        return SimpleNamespace(data=self.pending)


class MemoryClient:
    def __init__(self):
        self.tables = {}

    def table(self, name):
        return self.tables.setdefault(name, MemoryTable())


def build_report():
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    client = MemoryClient()
    report = {"mode": "synthetic-offline", "categories": {}, "opportunities": {}}
    for table, entries in fixture.items():
        key = "detail_url" if table == "scholarships" else "url"
        rows = [{**row, key: f"https://example.invalid/{table}/{i+1}"}
                for i, row in enumerate(entries)]
        raw = [*rows, dict(rows[-1]), {key: "javascript:invalid"}]
        _, quality = prepare_records(raw, key)
        new, updated, removed = sync_records(client, table, raw, key, batch_size=2)
        replay_new, replay_updated, replay_removed = sync_records(client, table, raw, key, batch_size=2)
        report["categories"][table] = {
            "received": len(raw), "inserted": new, "updated": updated, "removed": removed,
            **quality, "replay_inserted": replay_new, "replay_updated": replay_updated,
            "replay_removed": replay_removed,
        }
        report["opportunities"][table] = list(client.table(table).rows.values())
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = json.dumps(build_report(), ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.write_text(result, encoding="utf-8")
    else:
        print(result, end="")
