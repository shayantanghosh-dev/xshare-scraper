"""Explicit opt-ins for data sources; no network access or secrets."""
SOURCE_IDS = (
    "unstop-hackathons", "devfolio", "devpost", "hackerearth",
    "unstop-internships", "buddy4study", "linkedin", "indeed",
)


def enabled_sources(raw: str, enabled: bool) -> tuple[str, ...]:
    """Return known, explicitly authorized source IDs in registry order."""
    if not enabled:
        return ()
    requested = {part.strip().lower() for part in raw.split(",") if part.strip()}
    if not requested:
        raise ValueError("ENABLE_SCRAPING=true requires explicit ENABLED_SOURCES")
    if requested.difference(SOURCE_IDS):
        raise ValueError("ENABLED_SOURCES contains an unknown source ID")
    return tuple(source_id for source_id in SOURCE_IDS if source_id in requested)
