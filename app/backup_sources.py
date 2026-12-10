"""
Backup streaming sources.

When FlacJack's usual sources cannot deliver a track (every mirror fails, or a
mirror keeps sending a cut-off file), the track is looked up on a second pool
of "streaming" servers: the hifi-style API servers that Monochrome itself uses
for playback, listed in its public/instances.json.

Those servers speak TIDAL track IDs. Tracks from Monochrome's own catalog use
long "snowflake" IDs instead, so they are matched to the same recording on
TIDAL by ISRC (the international code printed on every commercial recording),
falling back to title + artist + duration. A match must agree on the recording,
never just a similar title.

Configuration:
  BACKUP_STREAMING=false           turn backups off entirely
  BACKUP_STREAMING_SOURCES=a,b     use exactly these servers instead of the
                                   list published by Monochrome
"""

import asyncio
import logging
import os
import re
import time
import unicodedata
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

logger = logging.getLogger(__name__)

INSTANCES_JSON_URL = "https://raw.githubusercontent.com/monochrome-music/monochrome/main/public/instances.json"
REFRESH_SECONDS = 6 * 3600
SOURCE_COOLDOWN_SECONDS = 300
MAPPING_TTL_SECONDS = 7 * 24 * 3600
NEGATIVE_TTL_SECONDS = 1800
# The whole backup lookup (match + stream URL) must finish within this many
# seconds, or the player gives up on the request before we answer.
LOOKUP_BUDGET_SECONDS = float(os.environ.get("BACKUP_LOOKUP_TIMEOUT", "12"))

# Monochrome excludes these from its own instance list.
_BLOCKED_RE = re.compile(r"\.squid\.wtf", re.IGNORECASE)
_SNOWFLAKE_RE = re.compile(r"\d{17,20}")
_TIDAL_ID_RE = re.compile(r"\d{1,16}")

# Used only when the published list cannot be fetched. Copied from
# monochrome-music/monochrome public/instances.json ("streaming").
BUNDLED_SOURCES = [
    "https://arran.monochrome.tf",
    "https://wolf.qqdl.site",
    "https://maus.qqdl.site",
    "https://vogel.qqdl.site",
    "https://katze.qqdl.site",
    "https://hund.qqdl.site",
    "https://hifi.p1nkhamster.xyz",
]


def _env_flag(name: str, default: bool) -> bool:
    raw = os.environ.get(name, "").strip().lower()
    if not raw:
        return default
    return raw in ("true", "1", "yes", "on")


BACKUP_STREAMING = _env_flag("BACKUP_STREAMING", True)
_CONFIGURED_SOURCES = [
    s.strip().rstrip("/") for s in os.environ.get("BACKUP_STREAMING_SOURCES", "").split(",") if s.strip()
]


def _clean_source_list(entries: Any) -> List[str]:
    """Accepts ["https://a", {"url": "https://b"}, ...]; drops blocked and non-https entries."""
    out: List[str] = []
    if not isinstance(entries, list):
        return out
    for entry in entries:
        url = entry.get("url") if isinstance(entry, dict) else entry
        if not isinstance(url, str):
            continue
        url = url.strip().rstrip("/")
        if url.startswith("https://") and not _BLOCKED_RE.search(url):
            out.append(url)
    return list(dict.fromkeys(out))


def _norm_text(value: Any) -> str:
    """Lowercase, accent-free, punctuation-free text for comparing titles and artists."""
    text = unicodedata.normalize("NFKD", str(value or "")).encode("ascii", "ignore").decode()
    text = re.sub(r"\((?:feat|ft|with)[^)]*\)|\[(?:feat|ft|with)[^\]]*\]", " ", text.lower())
    return re.sub(r"[^a-z0-9]+", " ", text).strip()


def _find_items(data: Any, depth: int = 0) -> List[Dict[str, Any]]:
    """First list stored under an "items" key anywhere in the reply (as Monochrome's client does)."""
    if depth > 6:
        return []
    if isinstance(data, dict):
        items = data.get("items")
        if isinstance(items, list):
            return [i for i in items if isinstance(i, dict)]
        for key in ("data", "tracks"):
            if key in data:
                found = _find_items(data[key], depth + 1)
                if found:
                    return found
        for value in data.values():
            found = _find_items(value, depth + 1)
            if found:
                return found
    elif isinstance(data, list):
        for value in data:
            found = _find_items(value, depth + 1)
            if found:
                return found
    return []


def _track_artists(t: Dict[str, Any]) -> str:
    names = [a.get("name") for a in t.get("artists") or [] if isinstance(a, dict) and a.get("name")]
    if not names and isinstance(t.get("artist"), dict):
        names = [t["artist"].get("name")]
    elif not names and isinstance(t.get("artist"), str):
        names = [t["artist"]]
    return " ".join(str(n) for n in names if n)


def pick_matching_track(
    items: List[Dict[str, Any]],
    *,
    isrc: Optional[str],
    title: str,
    artist: str,
    duration: Optional[float],
) -> Optional[str]:
    """
    Returns the TIDAL ID of the result that is the same recording, or None.
    Accepted: same ISRC (duration within 5 s when both are known), or same
    normalised title + an overlapping artist + duration within 3 s.
    """
    want_title = _norm_text(title)
    want_artist_words = set(_norm_text(artist).split())
    best: Optional[Tuple[float, str]] = None

    for raw in items:
        t = raw.get("item", raw)
        if not isinstance(t, dict) or t.get("id") is None:
            continue
        tid = str(t["id"])
        if not _TIDAL_ID_RE.fullmatch(tid):
            continue
        t_duration = t.get("duration")
        delta = (
            abs(float(t_duration) - float(duration))
            if isinstance(t_duration, (int, float)) and duration
            else None
        )
        same_isrc = bool(isrc) and str(t.get("isrc") or "").upper() == isrc.upper()

        if same_isrc:
            if delta is not None and delta > 5:
                continue
            score = 0.0 + (delta or 0)
        else:
            titles = {_norm_text(t.get("title")), _norm_text(f"{t.get('title') or ''} {t.get('version') or ''}")}
            if not want_title or want_title not in titles:
                continue
            if want_artist_words and not (want_artist_words & set(_norm_text(_track_artists(t)).split())):
                continue
            if delta is None or delta > 3:
                continue
            score = 100.0 + delta  # always ranked below an ISRC match

        if best is None or score < best[0]:
            best = (score, tid)
    return best[1] if best else None


class BackupSources:
    def __init__(self) -> None:
        self.enabled = BACKUP_STREAMING
        self._sources: List[str] = list(_CONFIGURED_SOURCES)
        self._loaded_at = 0.0
        self._load_lock = asyncio.Lock()
        self._cooldown: Dict[str, float] = {}
        # FlacJack track id -> (TIDAL id or "" for "no match", expiry)
        self._tidal_ids: Dict[str, Tuple[str, float]] = {}

    # ── Source list ──────────────────────────────────────────────────────────

    async def sources(self) -> List[str]:
        if _CONFIGURED_SOURCES:
            return list(_CONFIGURED_SOURCES)
        if self._sources and time.monotonic() - self._loaded_at < REFRESH_SECONDS:
            return list(self._sources)
        async with self._load_lock:
            if self._sources and time.monotonic() - self._loaded_at < REFRESH_SECONDS:
                return list(self._sources)
            fetched: List[str] = []
            try:
                from app.mirror_manager import mirror_manager

                client = await mirror_manager.get_client()
                resp = await client.get(INSTANCES_JSON_URL, timeout=8.0)
                if resp.status_code == 200:
                    data = resp.json()
                    fetched = _clean_source_list(data.get("streaming")) or _clean_source_list(data.get("api"))
            except Exception as e:
                logger.debug(f"[BACKUP] Could not fetch backup source list: {e}")
            if fetched:
                logger.info(f"[BACKUP] {len(fetched)} backup streaming sources available")
            self._sources = fetched or self._sources or list(BUNDLED_SOURCES)
            self._loaded_at = time.monotonic()
            return list(self._sources)

    def _usable(self, sources: List[str]) -> List[str]:
        now = time.monotonic()
        ready = [s for s in sources if self._cooldown.get(s, 0) <= now]
        return ready or sources  # if everything is cooling down, try anyway

    async def _get_json(self, path: str) -> Optional[Any]:
        """GETs path from the first backup source that answers with JSON."""
        import httpx

        from app.mirror_manager import mirror_manager

        client = await mirror_manager.get_client()
        timeout = httpx.Timeout(5.0, connect=2.5)
        for source in self._usable(await self.sources()):
            try:
                resp = await client.get(f"{source}{path}", timeout=timeout)
            except Exception as e:
                logger.debug(f"[BACKUP] {source}{path} failed: {e}")
                self._cooldown[source] = time.monotonic() + SOURCE_COOLDOWN_SECONDS
                continue
            if resp.status_code in (429, 500, 502, 503, 504):
                self._cooldown[source] = time.monotonic() + SOURCE_COOLDOWN_SECONDS
                continue
            if resp.status_code != 200:
                continue
            try:
                return resp.json()
            except ValueError:
                self._cooldown[source] = time.monotonic() + SOURCE_COOLDOWN_SECONDS
        return None

    # ── Track matching ───────────────────────────────────────────────────────

    async def find_tidal_id(self, track_id: str, meta: Optional[Dict[str, Any]]) -> Optional[str]:
        """The TIDAL ID for a FlacJack track ID, matching snowflake IDs by recording."""
        if _TIDAL_ID_RE.fullmatch(track_id):
            return track_id
        if not _SNOWFLAKE_RE.fullmatch(track_id):
            return None

        cached = self._tidal_ids.get(track_id)
        if cached and cached[1] > time.monotonic():
            return cached[0] or None

        meta = meta or {}
        isrc = meta.get("isrc") if isinstance(meta.get("isrc"), str) else None
        title = str(meta.get("title") or "")
        artist = str(meta.get("artist") or "")
        duration = meta.get("duration") if isinstance(meta.get("duration"), (int, float)) else None

        found: Optional[str] = None
        if isrc:
            data = await self._get_json(f"/search/?i={quote(isrc)}")
            found = pick_matching_track(_find_items(data), isrc=isrc, title=title, artist=artist, duration=duration)
        if not found and title:
            query = f"{artist} {title}".strip()
            data = await self._get_json(f"/search/?s={quote(query)}")
            found = pick_matching_track(_find_items(data), isrc=isrc, title=title, artist=artist, duration=duration)

        ttl = MAPPING_TTL_SECONDS if found else NEGATIVE_TTL_SECONDS
        self._tidal_ids[track_id] = (found or "", time.monotonic() + ttl)
        if len(self._tidal_ids) > 5000:
            now = time.monotonic()
            self._tidal_ids = {k: v for k, v in self._tidal_ids.items() if v[1] > now}
        if found:
            logger.info(f"[BACKUP] Track {track_id} matched to TIDAL track {found}" + (" by ISRC" if isrc else ""))
        else:
            logger.info(f"[BACKUP] No backup match for track {track_id} ({artist} - {title})")
        return found

    # ── Stream lookup ────────────────────────────────────────────────────────

    async def find_stream_urls(
        self,
        track_id: str,
        quality: str,
        meta: Optional[Dict[str, Any]],
        parse_payload,
        quality_chain: List[str],
    ) -> List[str]:
        """
        Direct audio URLs for the track from the backup pool, best quality first.
        `parse_payload(payload, tidal_id, tier)` turns a /track reply into a stream
        (FlacJack's existing parser), or None when nothing playable is in it.
        """
        if not self.enabled:
            return []
        try:
            return await asyncio.wait_for(
                self._find_stream_urls(track_id, quality, meta, parse_payload, quality_chain),
                timeout=LOOKUP_BUDGET_SECONDS,
            )
        except asyncio.TimeoutError:
            logger.warning(f"[BACKUP] Backup lookup for {track_id} took over {LOOKUP_BUDGET_SECONDS:.0f}s; giving up")
            return []

    async def _find_stream_urls(
        self,
        track_id: str,
        quality: str,
        meta: Optional[Dict[str, Any]],
        parse_payload,
        quality_chain: List[str],
    ) -> List[str]:
        tidal_id = await self.find_tidal_id(track_id, meta)
        if not tidal_id:
            return []

        urls: List[str] = []
        for tier in quality_chain:
            data = await self._get_json(f"/track/?id={tidal_id}&quality={tier}")
            payload = data.get("data", data) if isinstance(data, dict) else None
            if isinstance(payload, list):
                merged: Dict[str, Any] = {}
                for part in payload:
                    if isinstance(part, dict):
                        merged.update(part)
                payload = merged
            if not isinstance(payload, dict):
                continue
            stream = parse_payload(payload, tidal_id, tier)
            if stream is not None and stream.url:
                urls.append(stream.url)
                break  # best playable tier found
        return urls


backup_sources = BackupSources()
