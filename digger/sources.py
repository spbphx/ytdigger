"""
Searching YouTube Music, YouTube or YouTube Shorts and downloading their audio.
ytmusicapi -> search (with fallbacks through yt-dlp), yt-dlp -> download.

Requests are paced, and parallel downloads share a start interval. "Stop" interrupts waiting
for any request at once (Stopped).
"""
from __future__ import annotations

import os
import random
import re
import shutil
import sys
import threading
import time
import urllib.parse
from copy import copy
from io import StringIO
from pathlib import Path

from .dsp import ffmpeg_exe
from .i18n import T
from .youtube_dns import YouTubeDNS, use_youtube_dns


def video_candidate(value: str) -> dict | None:
    """Recognize a single YouTube video URL, including Shorts and shared links."""
    try:
        url = urllib.parse.urlparse(value.strip())
        host = (url.hostname or "").lower()
        if url.scheme not in ("http", "https") or url.username or url.password:
            return None
        if host in ("youtu.be", "www.youtu.be"):
            vid = url.path.strip("/").split("/")[0]
        elif host in ("youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "www.youtube-nocookie.com"):
            parts = url.path.strip("/").split("/")
            vid = (urllib.parse.parse_qs(url.query).get("v") or [""])[0] if parts[0] == "watch" else (
                parts[1] if len(parts) > 1 and parts[0] in ("shorts", "embed", "live", "v") else "")
        else:
            return None
        if not re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
            return None
        source = "ytshorts" if url.path.startswith("/shorts/") else "ytmusic" if host == "music.youtube.com" else "youtube"
        return dict(id=vid, url=f"https://www.youtube.com/watch?v={vid}", source=source)
    except (TypeError, ValueError):
        return None

# "The crate": genres where boom bap samples are usually dug (used when no tags are given)
CRATE = [
    "soul", "funk", "jazz funk", "rare groove", "northern soul", "deep funk", "psychedelic soul",
    "library music", "soundtrack", "bossa nova", "MPB brazil", "samba soul", "afrobeat",
    "ethiopian jazz", "gospel", "spiritual jazz", "soul jazz", "jazz fusion", "quiet storm",
    "sweet soul", "blaxploitation", "italian library", "french library", "turkish psych",
    "bollywood", "city pop", "latin soul", "boogaloo", "exotica", "easy listening", "lounge",
    "organ jazz", "rhodes", "harp jazz", "orchestral soul", "chicano soul", "disco funk",
    "modal jazz", "hard bop", "vocal jazz", "girl group", "doo wop", "psych rock", "prog rock",
    "folk", "reggae", "rocksteady", "dub", "highlife", "calypso", "jazz waltz", "philly soul",
    "chicago soul", "memphis soul", "new orleans funk", "boogie", "new jack swing", "acid jazz",
    "jazz piano", "vibraphone jazz", "flute jazz", "cinematic strings", "french pop", "yé-yé",
    "italian soundtrack", "spaghetti western", "brazilian jazz", "japanese jazz", "korean psych",
    "african funk", "cumbia", "salsa", "smooth jazz", "r&b ballad",
]
FLAVOR = ["", "", "", "rare", "obscure", "instrumental", "groove", "breaks", "deep", "original"]

BAD = re.compile(
    r"lo-?fi|\bremix|slowed|sped up|nightcore|\b8d\b|karaoke|tutorial|reaction|sample pack|"
    r"bass boosted|\b1 hour|full album|playlist|\bmix 20\d\d|ai cover|drumless|backing track|"
    r"\bfree beat|\bbeat tape|\bmashup",
    re.I,
)
TYPE_BEAT = re.compile(r"type beat", re.I)
REISSUE = re.compile(r"remaster|reissue|anniversary|deluxe|expanded|collection|best of|greatest|"
                     r"anthology|classics|essential|original|vintage|rare|compilation|hits|story|years",
                     re.I)
YEAR_RX = re.compile(r"(?<!\d)(19[4-9]\d|20[0-3]\d)(?!\d)")
DECADE_RX = re.compile(r"(?<!\d)(19)?[4-9]0\s*'?\s*(s|х|x|-е|е)\b|(?<!\d)19[4-9]\d(?!\d)", re.I)


# --------------------------------------------------------------------------- search queries
ONLY_HINTS = {          # words added to the query for "Only ..." (with several selected — one at random)
    "drums": ["drum break", "breakbeat", "drum intro", "drum solo", "breaks", "funky drums"],
    "bass": ["bass intro", "bass break", "bass solo", "funky bass", "bassline", "bass groove"],
    "vocal": ["a cappella", "vocal intro", "acapella", "gospel vocal", "vocal only", "chant"],
    "pads": ["ambient", "ambient intro", "atmospheric", "library ambient", "strings intro", "new age", "breakdown"],
}
PAUSE = (0.4, 1.2)       # random pause between requests to YouTube, seconds
_NETWORK_SLOTS = threading.Semaphore(2)  # at most one abandoned request plus its replacement
MAX_DOWNLOADS = 8
_DOWNLOAD_SLOTS = threading.Semaphore(MAX_DOWNLOADS)
SOURCES = {"ytmusic": "YouTube Music", "youtube": "YouTube", "ytshorts": "YouTube Shorts"}
RARE_HINTS = ["rare", "obscure", "private press", "deep", "unknown", "lost", "library", "promo"]


def video_url(vid: str, source: str = "ytmusic") -> str:
    if source == "ytshorts":
        return f"https://www.youtube.com/shorts/{vid}"
    host = "www.youtube.com" if source == "youtube" else "music.youtube.com"
    return f"https://{host}/watch?v={vid}"


def duration_limits(source: str) -> tuple[int, int]:
    # The decoder needs at least five seconds; Shorts can run up to three minutes.
    return (5, 180) if source == "ytshorts" else (95, 600)


def _extra(rng, only, rare) -> list[str]:
    """Optional extra words for the query: a hint for the selected "Only" type and/or a "rare" word."""
    extra = []
    if only and rng.random() < 0.65:
        extra.append(rng.choice(ONLY_HINTS[rng.choice(list(only))]))
    if rare and rng.random() < 0.5:
        extra.append(rng.choice(RARE_HINTS))
    return extra


def build_query(tags: str, y0: int | None, y1: int | None, rng: random.Random, only=(), rare=False,
                expand=False, exclude=()) -> str | None:
    """A search query from the user's tags (or a random genre of the crate) plus, sometimes, a year
    or decade and extra words. Three or more user words start unchanged; expand enables
    nonempty fallback hints after exhaustion, excluding queries with no fresh candidates.
    y0/y1 = None — years are not filtered and not added to the query.
    only — the selected "Only ..." types."""
    tags = (tags or "").strip()
    if len(tags.split()) >= 3:
        if not expand:
            return tags
        hints = [hint for hint in FLAVOR if hint]
        if y0 is None or y1 is None:
            hints.extend(["b-side", "album track", "deep cut", "session"])
        elif not DECADE_RX.search(tags):
            hints.extend(str(year) for year in range(y0, y1 + 1))
            hints.extend(f"{decade}s" for decade in sorted({year // 10 * 10 for year in range(y0, y1 + 1)}))
        for kind in only:
            hints.extend(ONLY_HINTS[kind])
        if rare:
            hints.extend(RARE_HINTS)
        variants = [f"{tags} {hint}" for hint in dict.fromkeys(hints)]
        variants = [query for query in variants if query not in exclude]
        return rng.choice(variants) if variants else None
    if y0 is None or y1 is None:
        extra = _extra(rng, only, rare)
        base = tags or rng.choice(CRATE)
        # without a year, vary the queries with "seasoning" words, otherwise the results would repeat
        fl = " ".join(extra) or rng.choice(FLAVOR + ["b-side", "album track", "deep cut", "groove", "session"])
        return " ".join(v for v in (base, fl) if v)
    year = rng.randint(y0, y1)
    ex = " ".join(_extra(rng, only, rare))
    if tags:
        if DECADE_RX.search(tags):
            return f"{tags} {ex}".strip()
        r = rng.random()
        if r < 0.55:
            return " ".join(v for v in (tags, ex, str(year)) if v)
        if r < 0.85:
            return " ".join(v for v in (tags, ex, f"{year // 10 * 10}s") if v)
        return " ".join(v for v in (tags, ex or rng.choice(FLAVOR), str(year)) if v)
    g = rng.choice(CRATE)
    fl = ex or rng.choice(FLAVOR)
    if rng.random() < 0.7:
        return " ".join(v for v in (g, fl, str(year)) if v)
    return " ".join(v for v in (g, fl, f"{year // 10 * 10}s") if v)


def parse_count(v) -> int | None:
    """'1.2M' / '345K' / '12,345 plays' / 9876 -> a number (Russian "тыс/млн" too)"""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return int(v)
    m = re.search(r"([\d.,]+)\s*([KMBkmb]|тыс|млн|млрд)?", str(v).replace("\u00a0", " "))
    if not m:
        return None
    num = m.group(1)
    mult = {"k": 1e3, "тыс": 1e3, "m": 1e6, "млн": 1e6, "b": 1e9, "млрд": 1e9}.get((m.group(2) or "").lower(), 1)
    try:
        if mult == 1:
            return int(num.replace(",", "").replace(".", ""))
        return int(float(num.replace(",", ".")) * mult)
    except ValueError:
        return None


def human_count(n: int | None) -> str:
    """A play count for people: 1.2M, 345K (in the interface language)."""
    if n is None:
        return ""
    if n >= 1_000_000:
        return T("{n}M", n=f"{n / 1e6:.1f}".removesuffix(".0"))
    if n >= 1000:
        return T("{n}K", n=n // 1000)
    return str(n)


# --------------------------------------------------------------------------- yt-dlp
class _Log:
    """Logger for yt-dlp: passes only the warnings that matter for the user into our log."""
    def __init__(self, log):
        self.log = log

    def debug(self, msg):
        pass

    def info(self, msg):
        pass

    def warning(self, msg):
        m = ANSI.sub("", str(msg))
        if any(s in m for s in ("Sign in", "bot", "JavaScript", "js runtime", "PO Token", "n challenge")):
            self.log("⚠ yt-dlp: " + m[:220])

    def error(self, msg):
        m = ANSI.sub("", str(msg))
        if is_bot_error(m) or "cookies" in m.lower():
            return            # we handle these ourselves and explain them in plain words
        self.log("✕ yt-dlp: " + m[:260])


def js_runtimes():
    """A JavaScript runtime for yt-dlp — YouTube requires one since November 2025 (Deno preferred)."""
    try:
        import deno  # pip install deno
        p = deno.find_deno_bin()
        if p and os.path.exists(p):
            return {"deno": {"path": str(p)}}
    except Exception:
        pass
    for name, key in (("deno", "deno"), ("node", "node"), ("qjs", "quickjs")):
        p = shutil.which(name)
        if p:
            return {key: {"path": p}}
    return None


ANSI = re.compile(r"\x1b\[[0-9;]*m")


def is_bot_error(m: str) -> bool:
    """Is this the "confirm you're not a bot" / sign-in wall?"""
    m = str(m)
    return ("Sign in to confirm" in m or "not a bot" in m or "confirm your age" in m.lower()
            or "LOGIN_REQUIRED" in m)


def is_cookie_read_error(m: str) -> bool:
    """Did reading a browser's cookies fail (browser missing, locked database, no access)?"""
    m = str(m).lower()
    return any(s in m for s in ("could not find", "cookie", "decrypt", "database is locked",
                                "keyring", "permission denied", "no such file", "unsupported browser"))


def is_rate_limit(e: Exception) -> bool:
    message = str(e).lower()
    return "429" in message or "too many requests" in message


def is_dns_error(e: Exception) -> bool:
    message = str(e).lower()
    return any(part in message for part in (
        "getaddrinfo failed", "[errno 11001]", "failed to resolve", "could not resolve host",
        "name or service not known", "temporary failure in name resolution", "nodename nor servname",
    ))


class Stopped(BaseException):
    """"Stop" was pressed — the network request is abandoned at once. Derived from BaseException so
    that ordinary `except Exception` blocks (ours or inside yt-dlp) don't swallow it."""


class BotBlocked(RuntimeError):
    """YouTube refuses even with cookies — there is no point in digging further."""


class StreamSkipped(RuntimeError):
    """A broadcast was rejected before downloading or handing any audio to analysis."""


def is_stream(info: dict) -> bool:
    """Use service metadata, including scheduled broadcasts and archived streams."""
    return (any(info.get(k) for k in ("is_live", "was_live", "is_upcoming", "isLive", "isLiveContent"))
            or info.get("live_status") in ("is_live", "is_upcoming", "post_live", "was_live"))


# the order in which browsers are tried when YouTube asks for cookies
if sys.platform == "darwin":
    COOKIE_BROWSERS = ["firefox", "safari", "chrome", "brave", "edge"]
elif os.name == "nt":
    COOKIE_BROWSERS = ["firefox", "edge", "chrome", "brave", "opera"]
else:
    COOKIE_BROWSERS = ["firefox", "chrome", "chromium", "brave"]


def explain_error(e: Exception) -> str:
    """A download/search error in plain words for the log."""
    m = ANSI.sub("", str(e))
    if isinstance(e, BotBlocked):
        return str(e)
    if is_bot_error(m):
        return T("YouTube asks you to confirm you're not a bot.")
    if is_rate_limit(e):
        return T("YouTube has temporarily limited requests (429). Wait 10–30 minutes.")
    if is_dns_error(e):
        if "Google DoH" in m:
            return T("Secure DNS for YouTube failed. Check access to dns.google and try again. {error}", error=m[:300])
        return T("DNS could not resolve a YouTube host. With Zapret, enable Secure DNS for YouTube in More settings. {error}",
                 error=m[:300])
    if "Private video" in m or "unavailable" in m.lower():
        return T("The track is unavailable in your region or removed — taking the next one.")
    if "ffmpeg" in m.lower():
        return T("ffmpeg problem: {e}", e=m[:200])
    return m[:300]


class Fetcher:
    """Everything that talks to YouTube: search, probing a track's metadata, downloading audio.
    One instance per dig; requests are paced (_pace) and interruptible (_run + stop)."""
    def __init__(self, tmp_dir: Path, log, cookies_browser: str | None = None, cookie_file: Path | None = None,
                 stop=None, source: str = "ytmusic", on_start=None, on_finish=None, on_wait=None, secure_dns=False):
        import yt_dlp  # noqa: F401  (check that it is installed)
        self.source = source if isinstance(source, str) and source in SOURCES else "ytmusic"
        self.stop = stop or (lambda: False)   # has "Stop" been pressed?
        self._on_start = on_start or (lambda: None)
        self._on_finish = on_finish or (lambda: None)
        self.on_wait = on_wait
        self._dns = YouTubeDNS() if secure_dns else None
        if self._dns:
            log(T("🌐 Secure DNS for YouTube is on (Google DoH)."))
        self.tmp = Path(tmp_dir)
        self.tmp.mkdir(parents=True, exist_ok=True)
        self.log = log
        self.cookies = (cookies_browser or "").strip().lower() or None
        self.cookie_file = str(cookie_file) if cookie_file and Path(cookie_file).exists() else None
        if self.cookie_file:
            log(T("🍪 Using cookies.txt from the program folder"))
        self.found_browser = None       # the browser whose cookies worked
        self._bad_browsers: set[str] = set()
        self._ytm = None
        self._last = 0.0                # when the previous request finished
        self._before_download = None
        self.js = js_runtimes()
        if not self.js:
            log(T("⚠ Deno/Node not found — YouTube may refuse to give audio. Run the start file again."))

    def _opts(self, **extra):
        """Options for yt_dlp.YoutubeDL (cookies, JS runtime, output template, pauses, stop hook)."""
        try:
            ffmpeg = ffmpeg_exe()
        except RuntimeError:
            ffmpeg = None
        o = dict(
            quiet=True, no_warnings=False, noprogress=True, noplaylist=True,
            retries=5, fragment_retries=5, extractor_retries=3, socket_timeout=25,
            ffmpeg_location=ffmpeg, logger=_Log(self.log),
            remote_components=["ejs:github"],
            outtmpl=str(self.tmp / "%(id)s.%(ext)s"),
            format="bestaudio/best",
            match_filter=self._reject_stream, wait_for_video=None,
            overwrites=True, cachedir=str(self.tmp / ".ytdlp-cache"),
            # don't hammer YouTube with back-to-back requests — like a normal listener, without a steady "robot rhythm"
            sleep_interval_requests=round(random.uniform(*PAUSE), 2), sleep_interval=1, max_sleep_interval=3,
        )
        o["progress_hooks"] = [self._hook]    # "Stop" breaks the download at the next chunk
        if self.js:
            o["js_runtimes"] = self.js
        if self.cookie_file:
            o["cookiefile"] = (StringIO(self.cookie_file.getvalue())
                               if isinstance(self.cookie_file, StringIO) else self.cookie_file)
        elif self.cookies:
            o["cookiesfrombrowser"] = (self.cookies,)
        o.update(extra)
        return o

    def _hook(self, d):
        """yt-dlp progress hook: raising here aborts the download."""
        if self.stop():
            raise Stopped()
        self._reject_stream(d.get("info_dict") or {})

    @staticmethod
    def _reject_stream(info, *, incomplete=False):
        if is_stream(info):
            raise StreamSkipped(T("live stream or broadcast — skipping"))

    def _pace(self):
        """Random pause between requests (0.4-1.2 s after the previous one ended); "Stop" interrupts it."""
        end = self._last + random.uniform(*PAUSE)
        while time.monotonic() < end:
            if self.stop():
                raise Stopped()
            time.sleep(min(0.05, max(0.0, end - time.monotonic())))
        if self.stop():
            raise Stopped()

    def _run(self, fn, slots=_NETWORK_SLOTS):
        """Stop waiting immediately; retain ownership and a bounded slot until the request exits."""
        box = {}
        while not slots.acquire(timeout=0.05):
            if self.stop():
                raise Stopped()
            if getattr(self, "on_wait", None):
                self.on_wait()
        if self.stop():
            slots.release()
            raise Stopped()

        def work():
            try:
                with use_youtube_dns(getattr(self, "_dns", None)):
                    box["r"] = fn()
            except BaseException as e:   # noqa: BLE001 — hand the error over to the caller
                box["e"] = e
            finally:
                slots.release()
                getattr(self, "_on_finish", lambda: None)()

        th = threading.Thread(target=work, daemon=True, name="net")
        getattr(self, "_on_start", lambda: None)()
        try:
            th.start()
        except BaseException:
            slots.release()
            getattr(self, "_on_finish", lambda: None)()
            raise
        while th.is_alive():
            th.join(0.05)
            if self.stop():
                raise Stopped()
            if getattr(self, "on_wait", None):
                self.on_wait()
        if self.stop():
            raise Stopped()
        if "e" in box:
            raise box["e"]
        return box["r"]

    def _done(self):
        """Remember when a request finished (the next pause counts from here)."""
        self._last = time.monotonic()

    # ------------------------------------------------------------- search
    def search(self, query: str, limit: int = 40) -> list[dict]:
        """Search the selected service. -> [dict(id, title, artist, album, duration, year, views)]"""
        self._pace()
        try:
            return self._run(lambda: self._search(query, limit))
        finally:
            self._done()

    def _search(self, query: str, limit: int) -> list[dict]:
        """Try the search methods one by one until one returns results."""
        errors = []
        dns_error = None
        methods = ((self._search_youtube_shorts,) if self.source == "ytshorts" else
                   (self._search_youtube,) if self.source == "youtube" else
                   (self._search_ytmusicapi, self._search_ytdlp_music, self._search_ytdlp_plain))
        for fn in methods:
            if self.stop():
                raise Stopped()
            try:
                res = fn(query, limit)
                if res:
                    return res
            except Exception as e:  # try the next method
                if is_rate_limit(e):
                    raise
                if is_dns_error(e):
                    dns_error = e
                    continue
                errors.append(f"{fn.__name__}: {str(e)[:120]}")
        if dns_error:
            raise dns_error
        if errors:
            self.log(T("⚠ search: {e}", e=" | ".join(errors)))
        return []

    def _search_ytmusicapi(self, query, limit):
        from ytmusicapi import YTMusic
        if self._ytm is None:
            self._ytm = YTMusic(language="en")
        out = []
        for r in self._ytm.search(query, filter="songs", limit=limit) or []:
            if is_stream(r):
                continue
            vid = r.get("videoId")
            if not vid:
                continue
            dur = r.get("duration_seconds")
            if not dur and r.get("duration"):
                try:
                    p = [int(v) for v in str(r["duration"]).split(":")]
                    dur = sum(v * 60 ** i for i, v in enumerate(reversed(p)))
                except Exception:
                    dur = None
            out.append(dict(
                id=vid, title=r.get("title") or "",
                artist=", ".join(a.get("name", "") for a in (r.get("artists") or []) if a.get("name")),
                album=(r.get("album") or {}).get("name") or "", duration=dur,
                year=r.get("year"), query=query, views=parse_count(r.get("views"))))
        return out

    def _flat(self, url, limit, *, shorts_only=False):
        """A search results page through yt-dlp without resolving each entry (fast)."""
        import yt_dlp
        with yt_dlp.YoutubeDL(self._opts(extract_flat="in_playlist", playlistend=limit,
                                         noplaylist=False, match_filter=None)) as y:
            if shorts_only:
                from .shorts import YoutubeShortsSearchIE
                y.add_info_extractor(YoutubeShortsSearchIE(y))
                info = y.extract_info(url, download=False, ie_key=YoutubeShortsSearchIE.ie_key())
            else:
                info = y.extract_info(url, download=False)
        out = []
        for e in (info or {}).get("entries") or []:
            if not e or not e.get("id") or is_stream(e):
                continue
            if shorts_only and "/shorts/" not in (e.get("url") or ""):
                continue  # ignore regular videos or unrelated shelves in a Shorts response
            out.append(dict(id=e["id"], title=e.get("title") or "",
                            artist=e.get("artist") or e.get("channel") or e.get("uploader") or "",
                            album=e.get("album") or "", duration=e.get("duration"), year=None,
                            views=parse_count(e.get("view_count"))))
        return out

    def _search_ytdlp_music(self, query, limit):
        res = self._flat("https://music.youtube.com/search?q=" + urllib.parse.quote_plus(query) + "#songs", limit)
        for r in res:
            r["query"] = query
        return res

    def _search_ytdlp_plain(self, query, limit):
        res = self._search_youtube(query + " official audio", min(limit, 30))
        for r in res:
            r["query"] = query
        return res

    def _search_youtube(self, query, limit):
        """Search all YouTube videos, without restricting results to official audio."""
        res = self._flat(f"ytsearch{limit}:{query}", limit)
        for r in res:
            r["query"] = query
        return res

    def _search_youtube_shorts(self, query, limit):
        """Use YouTube's Shorts type filter, rather than a keyword or short-video filter."""
        # YouTube expects an escaped filter token inside the URL-encoded parameter.
        params = urllib.parse.urlencode({"search_query": query, "sp": "EgIQCQ%3D%3D"})
        res = self._flat("https://www.youtube.com/results?" + params, limit, shorts_only=True)
        for r in res:
            r["query"] = query
        return res

    # ------------------------------------------------------------- probing + downloading
    def probe(self, cand: dict) -> dict:
        """Full metadata of a track (title, artist, duration, description with the year) without downloading."""
        self._reject_stream(cand)
        self._pace()
        try:
            return self._run(lambda: self._with_cookie_fallback(lambda: self._probe(cand)))
        finally:
            self._done()

    def for_track(self, before_download, stop):
        """Give a concurrent track its own cookie state and download start callback."""
        fetcher = copy(self)
        fetcher._bad_browsers = self._bad_browsers.copy()
        fetcher.found_browser = None
        if self.cookie_file:
            fetcher.cookie_file = StringIO(Path(self.cookie_file).read_text(encoding="utf-8"))
        fetcher._last = 0.0
        fetcher.on_wait = None
        fetcher.stop = stop
        fetcher._before_download = before_download
        return fetcher

    def download(self, cand: dict, info: dict | None = None) -> Path:
        """Download the best audio stream of a track into the tmp folder. -> path of the file"""
        self._reject_stream(cand)
        self._reject_stream(info or {})
        self._pace()

        def perform(metadata):
            if self._before_download:
                self._before_download()
            return self._download(cand, metadata)

        def job():
            try:
                try:
                    return perform(info)
                except Exception as e:
                    if is_rate_limit(e) or not is_bot_error(e):
                        raise
                # the stream links in info may have been fetched without cookies — get everything again
                return self._with_cookie_fallback(lambda: perform(None))
            except (Stopped, StreamSkipped):
                self._drop_partial(cand["id"])    # don't leave a half-downloaded file behind
                raise
        try:
            return self._run(job, _DOWNLOAD_SLOTS)
        finally:
            self._done()

    def _drop_partial(self, vid: str):
        """Delete all temporary files of this video id."""
        for f in self.tmp.glob(f"{vid}.*"):
            try:
                f.unlink()
            except OSError:
                pass

    def _with_cookie_fallback(self, fn):
        """YouTube asks "confirm you're not a bot" -> try the cookies of browsers where you have used
        YouTube (as if the request came from your browser). The first browser that works is kept."""
        try:
            return fn()
        except Exception as e:
            if is_rate_limit(e) or not is_bot_error(e):
                raise
            first = e
        if self.cookie_file:
            raise BotBlocked(T(
                "YouTube doesn't accept cookies.txt — the file seems outdated. Export it again (sign "
                "in to YouTube in the browser) or delete cookies.txt from the program folder.")) from first
        if self.cookies:
            self._bad_browsers.add(self.cookies)
        tried_any = False
        for b in COOKIE_BROWSERS:
            if b in self._bad_browsers:
                continue
            if self.stop():
                raise Stopped()
            self.cookies = b
            self.log(T("🍪 YouTube asks for confirmation — taking cookies from {b}…", b=b.capitalize()))
            try:
                res = fn()
                self.found_browser = b
                self.log(T("   ✓ it worked: digging on with {b} cookies (saved in settings)", b=b.capitalize()))
                return res
            except Exception as e2:
                if is_rate_limit(e2):
                    raise
                m = ANSI.sub("", str(e2))
                self._bad_browsers.add(b)
                if is_bot_error(m):
                    tried_any = True
                    self.log(T("   ✕ YouTube still refuses even with {b} cookies", b=b.capitalize()))
                elif is_cookie_read_error(m):
                    self.log(T("   – {b}: no cookies found (browser not installed or access denied)", b=b.capitalize()))
                else:
                    raise
        self.cookies = None
        if tried_any:
            raise BotBlocked(T(
                "YouTube refuses even with browser cookies. Open music.youtube.com in Firefox, sign "
                "in to your Google account (the “Sign in” button at the top right), play any track "
                "for a couple of seconds, then press “Dig” again. If that doesn't help, wait 30–60 "
                "minutes: YouTube has temporarily limited your IP.")) from first
        raise BotBlocked(T(
            "YouTube asks you to confirm you're not a bot, and browser cookies couldn't be read. Open "
            "music.youtube.com in Firefox, sign in and press “Dig” again. Plan B: put a cookies.txt "
            "file into the program folder (see README).")) from first

    def _probe(self, cand: dict) -> dict:
        import yt_dlp
        url = cand.get("url") or video_url(cand["id"], self.source)
        with yt_dlp.YoutubeDL(self._opts()) as y:
            info = y.extract_info(url, download=False)
        self._reject_stream(info or {})
        return info

    def _download(self, cand: dict, info: dict | None = None) -> Path:
        import yt_dlp
        if self.stop():
            raise Stopped()
        self._reject_stream(cand)
        self._reject_stream(info or {})
        url = cand.get("url") or video_url(cand["id"], self.source)
        for f in self.tmp.glob(f"{cand['id']}.*"):
            try:
                f.unlink()
            except OSError:
                pass
        delays = {"sleep_interval": 0, "max_sleep_interval": 0} if self._before_download else {}
        with yt_dlp.YoutubeDL(self._opts(**delays)) as y:
            done = None
            if info is not None:
                try:
                    done = y.process_ie_result(info, download=True)
                except StreamSkipped:
                    raise
                except Exception as e:
                    if is_rate_limit(e):
                        raise
                    done = None
            if done is None:
                if self.stop():
                    raise Stopped()
                done = y.extract_info(url, download=True)
        if self.stop():
            self._drop_partial(cand["id"])
            raise Stopped()
        self._reject_stream(done or {})
        path = None
        for d in (done or {}).get("requested_downloads") or []:
            if d.get("filepath") and os.path.exists(d["filepath"]):
                path = d["filepath"]
        if not path:
            files = [p for p in self.tmp.glob(f"{cand['id']}.*") if not p.name.endswith((".part", ".ytdl"))]
            if not files:
                raise RuntimeError(T("the file didn't download"))
            path = str(max(files, key=lambda p: p.stat().st_size))
        return Path(path)


# --------------------------------------------------------------------------- metadata
def era_check(cand: dict, info: dict, y0: int, y1: int, strict: bool):
    """Check that the recording really is from the wanted era (reissues of old recordings pass).
    -> (ok, year or None, explanation)"""
    desc = info.get("description") or ""
    text = " ".join(str(v) for v in (cand.get("title"), cand.get("album"), info.get("title"),
                                     info.get("album")) if v)
    m = re.search(r"℗\s*(\d{4})", desc)
    p_year = int(m.group(1)) if m else None
    rel = info.get("release_year")
    if not rel:
        mm = re.search(r"Released on:\s*(\d{4})", desc)
        rel = int(mm.group(1)) if mm else None
    txt_years = [int(v) for v in YEAR_RX.findall(text)]
    if cand.get("year"):
        try:
            txt_years.append(int(str(cand["year"])[:4]))
        except ValueError:
            pass
    in_range = lambda v: v is not None and y0 <= v <= y1

    # ℗ — the year of the sound recording; reissues usually keep the original one
    if p_year and in_range(p_year):
        return True, p_year, "℗"
    if any(in_range(v) for v in txt_years):
        return True, next(v for v in txt_years if in_range(v)), T("in the title")
    if rel and in_range(rel):
        return True, rel, T("release date")
    if strict:
        return False, rel or p_year, T("year not confirmed")
    newest = max([v for v in (p_year, rel) if v] or [0])
    if newest and newest < y0:
        return False, newest, T("too old")
    if newest and newest > y1:
        # a reissue of an old recording — let it through if there is a hint of that
        if REISSUE.search(text) or REISSUE.search(desc[:600]):
            return True, None, T("reissue")
        return False, newest, T("recorded {y}", y=newest)
    return True, None, T("year unknown")


def basic_filter(cand: dict, min_s=None, max_s=None, *, source="ytmusic") -> str | None:
    """Quick rejection by title/length; type beats are allowed on YouTube and Shorts."""
    if is_stream(cand):
        return T("live stream or broadcast — skipping")
    t = f"{cand.get('title', '')} {cand.get('album', '')} {cand.get('artist', '')}"
    if BAD.search(t) or (source not in ("youtube", "ytshorts") and TYPE_BEAT.search(t)):
        return T("not it (remix/lo-fi/beat)")
    d = cand.get("duration")
    lo, hi = duration_limits(source)
    min_s = lo if min_s is None else min_s
    max_s = hi if max_s is None else max_s
    if d and (d < min_s or d > max_s):
        return T("wrong length")
    return None
