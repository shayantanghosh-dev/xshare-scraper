from urllib.parse import urlsplit


def sync_records(client, table, records, key="url", batch_size=100):
    unique = {}
    for row in records:
        value = row.get(key)
        if not isinstance(value, str):
            continue
        try:
            url = urlsplit(value)
            if url.scheme not in ("http", "https") or not url.hostname:
                continue
        except ValueError:
            continue
        unique[value] = row
    rows = list(unique.values())
    new = updated = 0
    for i in range(0, len(rows), batch_size):
        chunk = rows[i:i + batch_size]
        existing = client.table(table).select(key).in_(key, [r[key] for r in chunk]).execute()
        known = {r[key] for r in existing.data or []}
        client.table(table).upsert(chunk, on_conflict=key).execute()
        new += sum(r[key] not in known for r in chunk)
        updated += sum(r[key] in known for r in chunk)
    return new, updated, 0
