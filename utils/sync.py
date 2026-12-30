from collections.abc import Mapping
from urllib.parse import urlsplit


def prepare_records(records, key="url"):
    """Validate URL keys and deduplicate, keeping the last record per exact URL."""
    unique = {}
    rejected = duplicates = 0
    for row in records:
        value = row.get(key) if isinstance(row, Mapping) else None
        if not isinstance(value, str) or not value or any(c.isspace() or ord(c) < 32 for c in value):
            rejected += 1
            continue
        try:
            url = urlsplit(value)
            if (url.scheme not in ("http", "https") or not url.hostname
                    or url.username is not None or url.password is not None
                    or "\\" in value):
                raise ValueError("invalid URL")
            _ = url.port  # invalid ports raise ValueError
        except ValueError:
            rejected += 1
            continue
        duplicates += value in unique
        unique[value] = dict(row)
    return list(unique.values()), {"rejected": rejected, "duplicates": duplicates}


def sync_records(client, table, records, key="url", batch_size=100):
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")
    rows, _ = prepare_records(records, key)
    new = updated = 0
    for i in range(0, len(rows), batch_size):
        chunk = rows[i:i + batch_size]
        existing = client.table(table).select(key).in_(key, [r[key] for r in chunk]).execute()
        known = {r[key] for r in existing.data or []}
        client.table(table).upsert(chunk, on_conflict=key).execute()
        new += sum(r[key] not in known for r in chunk)
        updated += sum(r[key] in known for r in chunk)
    return new, updated, 0
