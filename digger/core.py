"""
The main "digging" process: search -> era check -> download -> analysis -> loops -> files.

cut_track() is a pure function (it runs in analysis processes); Session writes a crate to disk;
Pipeline connects the network thread, the analysis processes and the writer thread;
run_dig / run_local / run_rerun are the three jobs the interface can start.
"""
from __future__ import annotations

import json
import queue
import random
import re
import shutil
import threading
import time
import traceback
import unicodedata
import uuid
from datetime import datetime
from pathlib import Path

import numpy as np

from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from . import dsp, i18n, iso, workers
from .i18n import P, T, set_lang
from .sources import (MAX_DOWNLOADS, SOURCES, BotBlocked, Fetcher, Stopped, StreamSkipped, basic_filter, build_query,
                      duration_limits, era_check, explain_error, human_count, is_dns_error, is_rate_limit, video_url,
                      video_candidate)

APP_DIR = Path(__file__).resolve().parent.parent
META_LOCK = threading.RLock()  # serialize saves, loop metadata changes and permanent deletions
DELETED_CRATES: set[Path] = set()
DELETED_LOOPS: dict[Path, set[str]] = {}

STEREO_DIR = "Stereo_24bit"
MS_DIR = "ModelSamples_mono16"
CHOPS_DIR = "Chops"
SRC_DIR = "Sources_mp3"
KEEP_AS_IS = (".mp3", ".wav", ".flac", ".aif", ".aiff")
PREFER_LABEL = {"any": "any loops", "breaks": "breaks", "melodic": "melody"}
ONLY_PHRASE = {"drums": "drums alone", "bass": "bass alone", "vocal": "voice without a beat", "pads": "pads alone"}


def what_label(p: dict) -> str:
    """What we are looking for — for the log."""
    return T(" or ").join(T(iso.KIND_LABEL[k]) for k in p["only"]) if p["only"] else T(PREFER_LABEL[p["prefer"]])

_TR = dict(zip("абвгдеёжзийклмнопрстуфхцчшщъыьэюя",
               ["a", "b", "v", "g", "d", "e", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p",
                "r", "s", "t", "u", "f", "h", "ts", "ch", "sh", "sch", "", "y", "", "e", "yu", "ya"]))


def translit(s: str) -> str:
    """Russian letters -> Latin (for file names)."""
    out = []
    for ch in s:
        low = ch.lower()
        if low in _TR:
            t = _TR[low]
            out.append(t.capitalize() if ch.isupper() and t else t)
        else:
            out.append(ch)
    return "".join(out)


def clean_title(title: str, maxlen: int = 20) -> str:
    """A short CamelCase title for file names: no brackets, remaster notes or featuring; ASCII only."""
    t = title or ""
    t = re.sub(r"\s*[\(\[][^\)\]]*[\)\]]", "", t)                       # (Remastered 2015), [Live]
    t = re.sub(r"\s+-\s+.*\b(remaster\w*|version|mix|mono|stereo|edit|live|single)\b.*$", "", t, flags=re.I)
    t = re.sub(r"\b(feat|ft)\.?\s.*$", "", t, flags=re.I)
    t = t.replace("'", "").replace("’", "").replace("`", "")
    t = translit(t)
    t = unicodedata.normalize("NFKD", t).encode("ascii", "ignore").decode()
    words = re.findall(r"[A-Za-z0-9]+", t)
    s = "".join((w[:1].upper() + (w[1:].lower() if w.isupper() and len(w) > 3 else w[1:])) for w in words)
    return (s[:maxlen] if maxlen else s) or "Untitled"


def slug(s: str, n=40) -> str:
    """A folder-name-safe slug of the tags ("random" if empty)."""
    s = translit(s or "")
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode()
    s = re.sub(r"[^A-Za-z0-9]+", "-", s).strip("-").lower()
    return s[:n] or "random"


def safe_name(s: str) -> str:
    """Remove characters that are not allowed in file names."""
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]+', "_", s).strip(" .")[:120] or "track"


# --------------------------------------------------------------------------- job state
class JobState:
    """Everything the interface polls about the running job: status, progress, log, tracks."""
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        self.job_id = uuid.uuid4().hex
        self.job_info = None
        self.status = "idle"
        self.progress = 0.0
        self.current = ""
        self.log_lines: list[str] = []
        self.log_total = 0
        self.tracks: list[dict] = []
        self.dig_name = ""
        self.stop = False
        self.found_cookies = ""
        self.note = ""          # the summary to show instead of "Done"
        self.stop_hooks = []    # what to do at once on "Stop" (kill the analysis processes)
        self.busy = False       # the job thread is still finishing (after "Stop" it no longer blocks a new job)
        self.background = 0
        self.tmp_dir = None

    def temporary_dir(self, root: Path) -> Path:
        """A job owns all of its disposable files, including abandoned network work."""
        with self.lock:
            if self.tmp_dir is None:
                self.tmp_dir = Path(root) / ".tmp" / self.job_id
                self.tmp_dir.mkdir(parents=True, exist_ok=True)
            return self.tmp_dir

    def background_started(self):
        with self.lock:
            self.background += 1

    def background_finished(self):
        with self.lock:
            self.background -= 1
        self.cleanup_temporary()

    def cleanup_temporary(self):
        """Only remove this job's tree after its last actual writer has finished."""
        with self.lock:
            if self.busy or self.background or self.tmp_dir is None:
                return
            path, self.tmp_dir = self.tmp_dir, None
        shutil.rmtree(path, ignore_errors=True)

    def request_stop(self):
        """"Stop": the window is free for a new dig right away. The network drops its request, the analysis
        processes are killed, and the job thread writes its summary into this (now old) JobState."""
        self.stop = True
        with self.lock:
            if self.status == "running":
                self.status = "stopped"
                self.current = ""
        for fn in list(self.stop_hooks):
            try:
                fn()
            except Exception:
                traceback.print_exc()

    def log(self, msg: str):
        """Add a timestamped line to the job log (the interface fetches new lines)."""
        with self.lock:
            self.log_lines.append(time.strftime("%H:%M:%S ") + msg)
            self.log_total += 1
            if len(self.log_lines) > 600:
                self.log_lines = self.log_lines[-500:]

    def snapshot(self, since=0):
        """A copy of the state for /api/state; `since` — how many log lines the window already has."""
        with self.lock:
            start = self.log_total - len(self.log_lines)
            since = max(0, since) if since <= self.log_total else 0
            return dict(status=self.status, progress=round(self.progress, 3), current=self.current,
                        job_id=self.job_id, log=self.log_lines[max(0, since - start):],
                        log_total=self.log_total, log_start=start, log_dropped=max(0, start - since),
                        tracks=self.tracks, dig=self.dig_name, found_cookies=self.found_cookies,
                        note=self.note, busy=self.busy)


# --------------------------------------------------------------------------- history
class History:
    """Video ids already used, so the same record is not dug twice."""
    def __init__(self, root: Path):
        self.path = root / ".crate_history.json"
        try:
            self.seen = set(json.loads(self.path.read_text("utf8")).get("seen", []))
        except Exception:
            self.seen = set()

    def add(self, vid):
        self.seen.add(vid)
        try:
            lst = list(self.seen)[-8000:]
            self.path.write_text(json.dumps({"seen": lst}), "utf8")
        except Exception:
            pass


# --------------------------------------------------------------------------- digging
DEFAULTS = dict(tags="", source="ytmusic", n_tracks=5, n_loops=3, bars=2, prefer="any", mode="stretch",
                bpm_min=60, bpm_max=120, y0=1960, y1=1999, strict_year=False,
                year_filter=False, bpm_filter=False,
                save_mp3=True, formats="stereo", chops=False, normalize=True, title_len=20,
                cookies_browser="", rare=False, sort_ms=False, only=[],
                expert_mode=False, parallel_downloads=False, download_workers=2, secure_dns=False)


def _int(v, lo, hi, d):
    try:
        return max(lo, min(hi, int(float(v))))
    except Exception:
        return d


def normalize_params(p: dict) -> dict:
    """Settings from the interface -> a complete, validated dict (unknown or broken values fall back to defaults)."""
    q = dict(DEFAULTS)
    q.update({k: v for k, v in (p or {}).items() if k in DEFAULTS})
    q["source"] = q["source"] if isinstance(q["source"], str) and q["source"] in SOURCES else "ytmusic"
    q["n_tracks"] = _int(q["n_tracks"], 1, 20, 5)
    q["n_loops"] = _int(q["n_loops"], 1, 8, 3)
    q["tags"] = q["tags"] if isinstance(q["tags"], str) else ""
    q["download_workers"] = _int(q["download_workers"], 1, MAX_DOWNLOADS, 2)
    q["bpm_min"] = _int(q["bpm_min"], 60, 120, 60) // 5 * 5
    q["bpm_max"] = _int(q["bpm_max"], q["bpm_min"], 120, 120) // 5 * 5
    q["y0"] = _int(q["y0"], 1940, 2025, 1960)
    q["y1"] = _int(q["y1"], q["y0"], 2025, 1999)
    q["title_len"] = _int(q["title_len"], 6, 60, 20)
    # "Only ..." — several at once are allowed (they work as OR); the first row is ignored then
    only = q["only"] or []
    if isinstance(only, str):
        only = only.split(",")
    if q["prefer"] == "drums":          # settings of version 1.0
        only, q["prefer"] = list(only) + ["drums"], "any"
    q["only"] = [k for k in iso.KINDS if k in only]
    q["prefer"] = q["prefer"] if q["prefer"] in PREFER_LABEL else "any"
    q["mode"] = q["mode"] if q["mode"] in ("stretch", "vinyl") else "stretch"
    q["formats"] = q["formats"] if q["formats"] in ("both", "stereo", "mono") else "stereo"
    for k in ("strict_year", "save_mp3", "chops", "normalize", "rare", "sort_ms", "year_filter", "bpm_filter",
              "expert_mode", "parallel_downloads", "secure_dns"):
        q[k] = bool(q[k]) and q[k] not in ("0", "false", "False")
    bars = (1, 2, 4, 8) if q["expert_mode"] else (1, 2, 4)
    q["bars"] = int(q["bars"]) if q["bars"] in (*bars, *map(str, bars)) else 2
    if not q["bpm_filter"]:                            # no filter — the full 60-120 range
        q["bpm_min"], q["bpm_max"] = 60, 120
    return q


def unique_name(base: str, taken: set) -> str:
    """A file name not used yet in this crate (adds _2, _3...)."""
    if base not in taken:
        return base
    for suf in "bcdefghijklmnopqrstuvwxyz":
        if base + suf not in taken:
            return base + suf
    return base + str(random.randint(100, 999))


def _new_dig_dir(root: Path, label: str) -> tuple[Path, str]:
    """Create the crate folder <date>_<tags>[_N]. -> (path, timestamp)"""
    root.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y-%m-%d_%H-%M")
    dig_dir = root / f"{stamp}_{slug(label)}"
    k = 2
    while True:
        try:
            if dig_dir.resolve() in DELETED_CRATES:
                raise FileExistsError()
            dig_dir.mkdir()
            break
        except FileExistsError:
            dig_dir = root / f"{stamp}_{slug(label)}_{k}"
            k += 1
    return dig_dir, stamp


def _loop_opts(p):
    """Rendering options shared by all loops of a record."""
    return dict(mode=p["mode"], bpm_min=p["bpm_min"], bpm_max=p["bpm_max"],
                fixed_bpm=None, max_stretch=0.05, normalize=p["normalize"], exact_bars=p["bars"] == 8)


def _max_stretch(p: dict, kind: str | None) -> float:
    """How much the tempo may be fitted. Vocals in "stretching" — as much as needed (pitch doesn't
    change), in "pitching" — up to +-15 %; everything else — up to +-5 %."""
    if kind == "vocal":
        return 0.15 if p["mode"] == "vinyl" else 1.0
    return 0.05


VOCAL_EDGE_DB = 6.0      # vocal loops whose start and end differ in loudness by more go to the end of the queue


def _queue(an, kind: str, cands: list[dict], rng) -> list[dict]:
    """Candidates of one "Only" type in the order they should be used:
    "clean" before "with extras", then by rank (with a little randomness, as in real digging).
    Spans with a predictable seam problem go last and are used only if nothing else is left:
      * vocals — loudness at the start and at the end differ a lot (the loop jumps at the restart);
      * off-grid pads — something new comes in during the last half second (it would be cut off).
    Also attaches purity (0..1) and the detector metrics for Debugging mode."""
    for c in cands:
        c["_r"] = c["rank"] + float(rng.normal(0, 0.012))
        late = False
        if kind == "drums":
            c["purity"] = an.drum_purity(c["t0"], c["t1"])
            c["dbg"] = {k: round(float(v), 3) for k, v in an.drum_metrics(c["t0"], c["t1"]).items()}
        else:
            m = an.iso_metrics(c["t0"], c["t1"])
            c["purity"] = float(np.clip(iso.score(m, kind), 0, 1))
            c["dbg"] = {k: round(float(v), 2) for k, v in m.items()}
            if kind == "vocal":
                jump = an.edge_jump(c["t0"], c["t1"])
                c["dbg"]["edge_jump"] = round(jump, 1)
                late = abs(jump) > VOCAL_EDGE_DB
            elif kind == "pads" and c.get("free"):
                late = an.late_entry(c["t0"], c["t1"])
                c["dbg"]["late_entry"] = bool(late)
        c["late"] = late
    return sorted(cands, key=lambda c: (c["late"], -c.get("grade", 2), -c["_r"]))


def cut_track(path, p: dict, hint_bpm: int | None = None, lenient: bool = False, tmp_dir=None) -> dict:
    """Analysis of one track and cutting of loops WITHOUT writing anything to disk — a pure function
    (the pipeline processes run it). hint_bpm — the most common BPM in the crate (beatless pads are cut
    to it). lenient — take as many loops as were found. tmp_dir — where ffmpeg temporarily puts the
    decoded audio (then it doesn't take the process's memory).
    -> dict(loops=[...with audio...], logs=[...], reason=None | "why the track didn't fit", tempo, tuning)"""
    set_lang(p.get("lang"))              # the analysis process writes its reasons in the interface language
    x = dsp.load_audio_i16(path, tmp_dir=tmp_dir)
    try:
        return _cut(x, p, hint_bpm, lenient)
    finally:
        dsp.release_audio(x)


def _cut(x, p: dict, hint_bpm, lenient) -> dict:
    """The body of cut_track(): analysis, candidate selection, rendering. x — int16 audio."""
    t_start = time.time()
    an = dsp.TrackAnalysis(x, want_iso=any(k in iso.ISO_KINDS for k in p["only"]))
    res = dict(loops=[], reason=None, tempo=round(an.tempo, 2), tuning=round(an.tuning, 1),
               logs=[T("   tempo ≈{tempo:.1f} BPM, tuning {tuning:+.0f} cents, analysis {sec:.1f} s",
                       tempo=an.tempo, tuning=an.tuning, sec=time.time() - t_start)])
    only, n = p["only"], p["n_loops"]
    free_ok = any(k in ("pads", "vocal") for k in only)   # a grid and an exact tempo aren't required for these
    why = an.rhythm_problem()
    if why and not free_ok:
        res["reason"] = T("{why} — won't loop cleanly", why=why)
        return res
    opts = _loop_opts(p)
    track_fit = dsp.choose_target(an.tempo, p["bpm_min"], p["bpm_max"], None, 0.05,
                                  exact_bars=opts["exact_bars"])
    if track_fit is None and not free_ok:
        res["reason"] = T("tempo {tempo:.1f} is outside the {a}–{b} range", tempo=an.tempo, a=p["bpm_min"], b=p["bpm_max"])
        return res

    rng = np.random.default_rng()
    if only:
        free_bpm = None
        if free_ok:
            if not why and track_fit:
                free_bpm = track_fit[0]
            elif hint_bpm and p["bpm_min"] <= hint_bpm <= p["bpm_max"]:
                free_bpm = int(hint_bpm)
            else:
                free_bpm = 5 * round((p["bpm_min"] + p["bpm_max"]) / 10)
        queues = {k: _queue(an, k, an.iso_candidates(k, p["bars"], free_bpm), rng) for k in only}
        dry = dsp.interleave_loops(queues, n, accept=lambda c: c)      # first guess of the picks (no rendering)
    else:
        free_bpm = None
        dry = an.pick_loops(n + 4, p["bars"], p["prefer"], rng)

    # Existing grid candidates share a target; confirmed local rescues may choose their own BPM.
    fixed = None
    grid = [c for c in dry[:n] if not c.get("free")]
    if grid:
        bt = an.beat_times
        reals = [60.0 * (c["e"] - c["s"]) / (bt[c["e"]] - bt[c["s"]]) for c in grid]
        fixed = dsp.choose_target(float(np.median(reals)), p["bpm_min"], p["bpm_max"], None, 0.05,
                                  exact_bars=opts["exact_bars"])
    free_target = fixed[0] if fixed else free_bpm
    accepted_spans = []

    def render_off_grid(c):
        kind = c.get("kind")
        bounds = an.phrase_bounds(c["t0"], c["t1"])
        r = dsp.render_local(an, c, p["bars"], dict(opts, kind=kind, max_stretch=_max_stretch(p, kind),
                                                 free_bpm=free_target, phrase_bounds=bounds))
        if r and not any(r["src_start"] < b - 0.005 and r["src_end"] > a + 0.005 for a, b in accepted_spans):
            c.update(t0=r["src_start"], t1=r["src_end"], free=r.get("free", False),
                     sig=an.sig_at(r["src_start"], r["src_end"]))
            return r
        if bounds:
            return None                    # try another candidate instead of cutting through a known phrase
        return dsp.render_free(an, c["t0"], p["bars"], free_target, dict(opts, kind=c.get("kind")))

    def render(c):
        """Render one candidate -> loop dict with audio (or None if it can't be fitted / has a bad seam)."""
        kind = c.get("kind")
        if c.get("free"):
            r = render_off_grid(c)
        else:
            ms = _max_stretch(p, kind)
            o = dict(opts, kind=kind, max_stretch=ms)
            if fixed:
                o.update(fixed_bpm=fixed[0], max_stretch=max(0.07, ms))
            r = dsp.render_loop(an, c["s"], c["e"], o)
            if r is None and kind == "pads" and free_target:
                r = render_off_grid(c)
        if r:
            accepted_spans.append((r["src_start"], r["src_end"]))
            r["score"] = round(float(c.get("rank", c.get("score", 0))), 3)
            if kind:
                grade = int(r.get("grade", c.get("grade", 2)))
                r.update(kind=kind, mixed=grade < 2, grade=grade,
                         purity=r.get("purity", round(float(c.get("purity", 0)), 2)),
                         dbg={**c.get("dbg", {}), **r.get("dbg", {})})
        return r

    if only:          # several "Only" types take turns; inside a type — cleanest first
        rendered = dsp.interleave_loops(queues, n, accept=render)
    else:
        rendered = []
        for c in dry:
            if len(rendered) >= n:
                break
            r = render(c)
            if r:
                rendered.append(r)

    need = 1 if only else n               # isolated parts are rare — one loop is enough
    if len(rendered) < need and not lenient:
        res["reason"] = (T("no parts with {what} — taking another record",
                           what=T(" or ").join(T(ONLY_PHRASE[k]) for k in only))
                         if only else T("found only {k} good loop(s) of {n}", k=len(rendered), n=n))
        return res
    if not rendered:
        res["reason"] = T("no clean loop found")
        return res
    if not only:
        rendered.sort(key=lambda r: r["src_start"])      # "Any/Breaks/Melody": in track order
    res["loops"] = rendered
    return res


class Session:
    """One "crate": a folder, metadata, unique names."""

    def __init__(self, root: Path, state: JobState, p: dict, label: str):
        self.root, self.state, self.p = root, state, p
        self.dig_dir, stamp = _new_dig_dir(root, label)
        self.meta = dict(created=stamp, params=p, tracks=[])
        self.taken: set[str] = set()
        self.lock = threading.Lock()
        self.log = state.log
        with state.lock:
            state.dig_name = self.dig_dir.name
            state.tracks = []
        self.log(T("📦 New crate: {name}", name=self.dig_dir.name))
        self.log(T("🎚 Tempo fit: pitching (tempo and pitch change together)") if p["mode"] == "vinyl"
                 else T("🎚 Tempo fit: stretching (hits stay in place, same pitch)"))

    def common_bpm(self) -> int | None:
        """The most common BPM among the loops of this crate."""
        with self.lock:
            c = Counter(l["bpm"] for t in self.meta["tracks"] for l in t["loops"])
        return c.most_common(1)[0][0] if c else None

    def save(self, path: Path, track: dict, res: dict):
        """Write loops to disk and to dig.json (only in the main process — unique names are decided here)."""
        with META_LOCK:
            if self.dig_dir.resolve() in DELETED_CRATES:
                return
            self._save(path, track, res)

    def _save(self, path: Path, track: dict, res: dict):
        p, log = self.p, self.log
        label = f"{track['artist']} — {track['title']}"
        short = clean_title(track["title"], p["title_len"])
        track.update(tempo=res["tempo"], tuning=res["tuning"], loops=[])
        dig_dir = self.dig_dir
        for i, r in enumerate(res["loops"], 1):
            letter = iso.LETTER.get(r.get("kind"), "")          # Amin95BQuark1 — the type letter goes after the key
            name = unique_name(f"{r['key']}{r['bpm']}{letter}{short}{i}", self.taken)
            self.taken.add(name)
            files = {}
            if p["formats"] in ("both", "stereo"):
                d = dig_dir / STEREO_DIR
                d.mkdir(exist_ok=True)
                dsp.write_wav(d / f"{name}.wav", r["audio"], bits=24)
                files["stereo"] = f"{STEREO_DIR}/{name}.wav"
            if p["formats"] in ("both", "mono"):
                rel = f"{MS_DIR}/{r['key']}/{r['bpm']:03d} BPM" if p["sort_ms"] else MS_DIR
                d = dig_dir / rel
                d.mkdir(parents=True, exist_ok=True)
                dsp.write_wav(d / f"{name}.wav", r["audio"].mean(1), bits=16)
                files["mono"] = f"{rel}/{name}.wav"
            if p["chops"]:
                d = dig_dir / CHOPS_DIR / name
                d.mkdir(parents=True, exist_ok=True)
                a = r["audio"]
                L = len(a) // 8
                for j in range(8):
                    piece = a[j * L:(j + 1) * L].copy()
                    fo = min(len(piece) // 4, int(0.006 * dsp.SR))
                    piece[-fo:] *= np.linspace(1, 0, fo)[:, None]
                    dsp.write_wav(d / f"{name}_{j + 1}.wav", piece.mean(1), bits=16)
            loop = {k: v for k, v in r.items() if k != "audio"}
            loop.update(name=name, files=files, n=i, steps=int(round(r["bars"] * 16)),
                        peaks=dsp.waveform_peaks(r["audio"]))
            track["loops"].append(loop)
        if p["save_mp3"]:
            self._keep_source(path, track, label)
        with self.lock:
            self.meta["tracks"].append(track)
        with self.state.lock:
            self.state.tracks = list(self.meta["tracks"])
        write_meta(dig_dir, self.meta)
        log(f"✅ {label}: " + ", ".join(l["name"] for l in track["loops"]))

    def _keep_source(self, path: Path, track: dict, label: str):
        """The source track next to the loops — the record can be re-run from it without YouTube."""
        d = self.dig_dir / SRC_DIR
        d.mkdir(exist_ok=True)
        base = safe_name(label.replace(" — ", " - "))
        try:
            if path.suffix.lower() in KEEP_AS_IS:          # mp3/wav/flac are copied without re-encoding
                dst = d / (base + path.suffix.lower())
                shutil.copy2(path, dst)
            else:
                dst = d / (base + ".mp3")
                dsp.save_mp3(path, dst)
            track["src"] = f"{SRC_DIR}/{dst.name}"
        except Exception as e:
            self.log(T("   (source not kept: {e})", e=str(e)[:120]))

    def finish(self, n_records):
        """Final save; an empty crate folder is removed. -> crate folder or None"""
        with META_LOCK:
            if self.dig_dir.resolve() in DELETED_CRATES:
                return None
            return self._finish(n_records)

    def _finish(self, n_records):
        write_meta(self.dig_dir, self.meta)
        total = sum(len(t["loops"]) for t in self.meta["tracks"])
        if total == 0:
            shutil.rmtree(self.dig_dir, ignore_errors=True)
            with self.state.lock:
                self.state.dig_name = ""
        self.log(T("🏁 Done: {n} {rw}, {total} {lw}", n=n_records, rw=P(n_records, "record"),
                   total=total, lw=P(total, "loop")) + (f" → {self.dig_dir}" if total else ""))
        return self.dig_dir if total else None


class Pipeline:
    """The pipeline: tracks are analysed in separate processes (workers.Analyzer), and the results are
    written only by this process — in one writer thread, one at a time (no races for names and
    dig.json). Meanwhile the network downloads the next track."""

    TASK_TIMEOUT = 600.0       # analysis + saving, per track (also checked while the producer waits)
    FINISH_TIMEOUT = 600.0     # always bound final draining, even without Stop
    STOP_TIMEOUT = 5.0
    SAVER_JOIN_TIMEOUT = 10.0

    def __init__(self, sess: "Session", state: JobState, total: int, lenient: bool = False, on_accept=None):
        self.sess, self.state, self.p = sess, state, sess.p
        self.total, self.lenient, self.on_accept = total, lenient, on_accept
        self.log = state.log
        self.pool = workers.Analyzer(self.log, tasks=total, tmp=state.temporary_dir(sess.root) / "analysis",
                                     on_start=state.background_started, on_finish=state.background_finished)
        if self.pool.parallel and self.pool.n > 1:
            self.log(T("⚙ Analysing in {n} parallel processes", n=self.pool.n))
        self.cv = threading.Condition()
        self.pending: dict[int, str] = {}         # sent to analysis, not written yet: number -> title
        self._started: dict[int, float] = {}
        self._closed = threading.Event()
        self.accepted = 0
        self.net = ""                             # what the network is doing right now (for the status line)
        self._n = 0
        self.q: queue.Queue = queue.Queue(maxsize=self.slots + 1)  # one extra slot for the shutdown sentinel
        self.saver = threading.Thread(target=self._save_worker, daemon=True, name="saver")
        state.background_started()
        try:
            self.saver.start()
        except BaseException:
            state.background_finished()
            self.pool.kill()
            raise
        self._stop_hook = self.pool.kill
        state.stop_hooks.append(self._stop_hook)  # "Stop" — at once, even if the network is busy downloading

    @property
    def slots(self) -> int:
        """How many tracks to keep in analysis at the same time."""
        return self.pool.n if self.pool.parallel else 1

    def counts(self) -> tuple[int, int]:
        with self.cv:
            return self.accepted, len(self.pending)

    def submit(self, path, track: dict, cleanup: bool = True):
        """Hand a downloaded track to analysis. cleanup — delete the file when it is no longer needed."""
        # Local imports also use backpressure; finished results can contain large audio arrays.
        while self.counts()[1] >= self.slots and not self.state.stop:
            self.wait()
        if self.state.stop or self._closed.is_set():
            if cleanup:
                self._cleanup(Path(path))
            return
        self._check_health()
        label = f"{track['artist']} — {track['title']}"
        with self.cv:
            self._n += 1
            key = self._n
            self.pending[key] = label
            self._started[key] = time.monotonic()
        try:
            self.status()
            p = dict(self.p, lang=i18n.LANG)              # language of messages — the current interface language
            fut = self.pool.submit(cut_track, str(path), p, self.sess.common_bpm(), self.lenient, self.pool.tmp)
        except BaseException:
            with self.cv:
                self.pending.pop(key, None)
                self._started.pop(key, None)
                self.cv.notify_all()
            if cleanup:
                self._cleanup(Path(path))
            raise

        def done(f):
            with self.cv:
                if not self._closed.is_set():
                    self.q.put_nowait((key, f, Path(path), track, label, cleanup))
                    return
            if cleanup:
                self._cleanup(Path(path))

        fut.add_done_callback(done)

    def _cleanup(self, path: Path):
        try:
            path.unlink(missing_ok=True)
        except OSError as e:
            self.log(T("⚠ Temporary file not removed: {e}", e=str(e)[:200]))

    def _check_health(self):
        """Fail the job instead of waiting forever for a dead saver or stuck analysis."""
        if not self.saver.is_alive():
            raise RuntimeError(T("The saving thread stopped unexpectedly. Try digging again."))
        with self.cv:
            expired = any(time.monotonic() - started >= self.TASK_TIMEOUT for started in self._started.values())
        if expired:
            raise RuntimeError(T("Analysis or saving timed out. Try fewer records or restart the program."))

    def _save_worker(self):
        try:
            self._save_loop()
        finally:
            self.state.background_finished()

    def _save_loop(self):
        """Writer thread: takes finished analyses from the queue and saves them one at a time."""
        while True:
            item = self.q.get()
            if item is None:
                return
            key, fut, path, track, label, cleanup = item
            try:
                if not self._closed.is_set():
                    self._handle(fut, path, track, label)
            except Exception as e:
                self.log(T("✕ {label}: not saved ({e})", label=label, e=str(e)[:200]))
                traceback.print_exc()
            finally:
                try:
                    if cleanup:
                        self._cleanup(path)
                finally:
                    with self.cv:
                        self.pending.pop(key, None)
                        self._started.pop(key, None)
                        self.cv.notify_all()
                try:
                    self.status()
                except Exception:
                    traceback.print_exc()
                # Future.result() can own tens of MB while the next q.get() blocks.
                del item, fut, path, track

    def _handle(self, fut, path: Path, track: dict, label: str):
        """Log the result of one analysis and save its loops if the track fits."""
        if self.state.stop or fut.cancelled():
            return
        try:
            res = fut.result()
        except workers.BrokenProcessPool:
            self.log(T("✕ {label}: the analysis process crashed (maybe out of memory) — skipping", label=label))
            return
        except Exception as e:
            self.log(f"✕ {label}: {str(e)[:300]}")
            return
        for line in res["logs"]:
            self.log(f"   {line.strip()} — {track['title'][:40]}")
        if res["reason"]:
            self.log(f"⏭ {label}: {res['reason']}")
            return
        with self.cv:
            if self.accepted >= self.total and not self.lenient:
                return                            # already have enough (just in case)
        self.sess.save(path, track, res)
        with self.cv:
            self.accepted += 1
            self.cv.notify_all()
        if self.on_accept:
            self.on_accept(track)

    def wait(self, timeout: float = 0.5):
        if not self.state.stop:
            self._check_health()
        with self.cv:
            self.cv.wait(timeout)

    def status(self, net: str | None = None):
        """Update the status line and the progress bar (net — what the network is doing)."""
        if net is not None:
            self.net = net
        with self.cv:
            names = [n.split(" — ", 1)[-1][:28] for n in self.pending.values()]
            acc, busy = self.accepted, len(self.pending)
        parts = [self.net] if self.net else []
        if names:
            parts.append(T("analysing: {names}", names=", ".join(names)))
        with self.state.lock:
            self.state.current = " · ".join(parts) or T("Working…")
            self.state.progress = min(0.999, (acc + 0.5 * busy) / max(1, self.total))

    def finish(self):
        """Drain with a watchdog, then shut down without an unbounded executor wait."""
        failed = True
        shutdown_error = None
        deadline = time.monotonic() + self.FINISH_TIMEOUT
        stopped = False
        try:
            self.status(net="")
            while True:
                if self.state.stop and not stopped:
                    stopped = True
                    self.pool.kill()
                    deadline = min(deadline, time.monotonic() + self.STOP_TIMEOUT)
                with self.cv:
                    if not self.pending:
                        break
                if time.monotonic() >= deadline:
                    if stopped:
                        break
                    raise RuntimeError(T("Analysis or saving timed out. Try fewer records or restart the program."))
                self.wait(0.3)
            failed = False
        finally:
            # Late callbacks release their source files instead of filling an abandoned queue.
            with self.cv:
                self._closed.set()
            # One teardown failure must not skip the remaining steps or hide the drain error.
            shutdown = self.pool.kill if failed or self.state.stop else self.pool.close
            for step in (shutdown, lambda: self.q.put_nowait(None),
                         lambda: self.saver.join(timeout=self.SAVER_JOIN_TIMEOUT)):
                try:
                    step()
                except Exception as e:
                    if shutdown_error is None:
                        shutdown_error = e
                    traceback.print_exc()
            if self._stop_hook in self.state.stop_hooks:
                self.state.stop_hooks.remove(self._stop_hook)
        if self.saver.is_alive():
            # Do not race Session.finish against a writer still inside save().
            raise RuntimeError(T("The saving thread did not finish. Restart the program before digging again."))
        if shutdown_error is not None:
            raise shutdown_error


def run_dig(params: dict, root: Path, state: JobState):
    """Dig on the selected service, feeding downloaded tracks to the analysis pipeline."""
    if video_candidate(params.get("tags", "")):
        return run_video(params, root, state)
    p = normalize_params(params)
    sess = Session(root, state, p, p["tags"])
    log = state.log
    log(T("🔎 Source: {source}", source=SOURCES[p["source"]]))
    log(T("🎛 Tags: {tags}; {years}; {bpm}; {n} records × {k} loops, {bars} bar(s)",
          tags=p["tags"] or T("none, random records"),
          years=T("years {a}–{b}", a=p["y0"], b=p["y1"]) if p["year_filter"] else T("any years"),
          bpm=f"BPM {p['bpm_min']}–{p['bpm_max']}" if p["bpm_filter"] else T("any BPM"),
          n=p["n_tracks"], k=p["n_loops"], bars=p["bars"]))
    hist = History(root)
    rng = random.Random()
    try:
        fetcher = Fetcher(state.temporary_dir(root) / "downloads", log, p["cookies_browser"],
                          cookie_file=APP_DIR / "cookies.txt", stop=lambda: state.stop, source=p["source"],
                          on_start=state.background_started, on_finish=state.background_finished,
                          secure_dns=p["secure_dns"])
    except ImportError:
        raise RuntimeError(T("yt-dlp is not installed. Launch the program with the start file — it "
                             "installs everything."))

    n = p["n_tracks"]
    pool: list[dict] = []
    tried: set[str] = set()
    attempts = queries = empty_streak = 0
    long_query = len(p["tags"].split()) >= 3
    expand_query = False
    exhausted_queries: set[str] = set()
    max_attempts, max_queries = n * 12, n * 10
    if p["only"]:                         # isolated parts are rare — dig deeper
        max_attempts, max_queries = n * 25, n * 20
    if p["rare"]:
        max_queries += n * 6
    rare_limit, popular_streak = 150_000, 0
    if p["rare"]:
        log(T("💎 Looking for rare ones: records with the fewest plays first (up to 150K)"))
    if p["only"]:
        log(T("🎯 Looking for: {what}. Clean parts first, then parts with extras; such parts are rare, "
              "so digging takes longer",
              what=what_label(p)))
    pipe = Pipeline(sess, state, n, on_accept=lambda t: hist.add(t["id"]))
    fetcher.on_wait = getattr(pipe, "_check_health", None)
    limit = p["download_workers"] if p["expert_mode"] and p["parallel_downloads"] else 1
    executor = ThreadPoolExecutor(max_workers=limit, thread_name_prefix="download") if limit > 1 else None
    downloads = {}
    net_stopped = threading.Event()
    cancelled = threading.Event()
    start_lock = threading.Lock()
    rare_lock = threading.Lock()
    next_start = 0.0
    exhausted = False

    def before_download():
        nonlocal next_start
        with start_lock:
            while True:
                if state.stop or cancelled.is_set() or net_stopped.is_set():
                    raise Stopped()
                delay = next_start - time.monotonic()
                if delay <= 0:
                    next_start = time.monotonic() + random.uniform(0.6, 1.2)
                    return
                cancelled.wait(min(delay, 0.05))

    def remember_browser(client):
        if client.found_browser:
            with state.lock:
                state.found_cookies = client.found_browser

    def network_error(label, e):
        if isinstance(e, StreamSkipped):
            log(f"⏭ {label}: {e}")
        elif isinstance(e, BotBlocked):
            net_stopped.set()
            log(f"⛔ {e}")
            log(T("   Network stopped so as not to burn through records; finishing what's already "
                  "downloaded."))
        else:
            msg = explain_error(e)
            log(f"✕ {label}: {msg}")
            if is_dns_error(e):
                net_stopped.set()
                with state.lock:
                    state.note = msg
            if is_rate_limit(e):
                net_stopped.set()
                log(T("   Network stopped so YouTube doesn't restrict more; finishing what's already "
                      "downloaded."))
            if not isinstance(e, RuntimeError):
                traceback.print_exc()

    def check_rare(label, views):
        nonlocal rare_limit, popular_streak
        with rare_lock:
            if views is not None and views > rare_limit:
                log(T("⏭ {label}: too well known ({views} plays)", label=label, views=human_count(views)))
                popular_streak += 1
                if popular_streak >= 6 and rare_limit < 3_000_000:
                    rare_limit *= 2
                    popular_streak = 0
                    log(T("   (nothing rare here — raising the limit to {n})", n=human_count(rare_limit)))
                return False
            popular_streak = 0
            return True

    def fetch_track(client, cand, label):
        if net_stopped.is_set():
            return None
        try:
            info = client.probe(cand)
            title = info.get("track") or cand.get("title") or info.get("title") or "Untitled"
            artist = (info.get("artist") or cand.get("artist") or info.get("creator") or
                      (info.get("uploader") or "").replace(" - Topic", "") or "Unknown")
            if len(artist) > 60:
                artist = artist.split(",")[0].strip()
            label = f"{artist} — {title}"
            dur = info.get("duration") or cand.get("duration") or 0
            min_s, max_s = duration_limits(p["source"])
            if dur and (dur < min_s or dur > max_s):
                log(T("⏭ {label}: length {sec} s — skipping", label=label, sec=int(dur)))
                return None
            views = info.get("view_count")
            if views is None:
                views = cand.get("views")
            if p["rare"] and not check_rare(label, views):
                return None
            if p["year_filter"]:
                ok, year, why = era_check(cand, info, p["y0"], p["y1"], p["strict_year"])
                if not ok:
                    log(T("⏭ {label}: wrong era ({why})", label=label, why=why))
                    return None
            else:
                year = era_check(cand, info, 1900, 2100, False)[1]
            if not executor:
                pipe.status(net=T("Downloading: {label}", label=label))
            extra = [str(year)] if year else []
            if views is not None:
                extra.append(T("{views} plays", views=human_count(views)))
            log(f"⬇ {label}" + (f" ({', '.join(extra)})" if extra else ""))
            track = dict(id=cand["id"], title=title, artist=artist,
                         album=info.get("album") or cand.get("album") or "", year=year,
                         url=video_url(cand["id"], p["source"]), source=p["source"], query=cand.get("query", ""),
                         thumb=info.get("thumbnail") or "", views=views)
            return client.download(cand, info), track
        except Exception as e:
            network_error(label, e)
            return None
        finally:
            remember_browser(client)

    try:
        while True:
            if state.stop:
                log(T("⏹ Stopped"))
                break
            acc, busy = pipe.counts()
            if acc >= n:
                break
            ready = next((f for f in downloads if f.done()), None)
            if ready is not None and busy < pipe.slots:
                downloads.pop(ready)
                try:
                    result = ready.result()
                except Stopped:
                    result = None
                if result:
                    pipe.submit(*result)
                continue
            # Reserve a result slot for every download and bound the number waiting for analysis.
            if (exhausted or net_stopped.is_set() or acc + busy + len(downloads) >= n
                    or len(downloads) >= limit or (not executor and busy >= pipe.slots)):
                if (exhausted or net_stopped.is_set()) and not downloads:
                    break
                pipe.status(net=T("Downloading: {label}", label=next(iter(downloads.values())))
                            if downloads else "")
                pipe.wait(0.1 if downloads else 0.5)
                continue
            if attempts >= max_attempts:
                log(T("😕 Went through too many records — try other tags or loosen the filters."))
                exhausted = True
                continue
            if not pool:
                if queries >= max_queries or empty_streak >= 6:
                    log(T("😕 The search finds nothing more. Try other tags."))
                    exhausted = True
                    continue
                yr = (p["y0"], p["y1"]) if p["year_filter"] else (None, None)
                q = build_query(p["tags"], *yr, rng, only=p["only"], rare=p["rare"],
                                expand=expand_query, exclude=exhausted_queries)
                if q is None:
                    log(T("😕 The search finds nothing more. Try other tags."))
                    exhausted = True
                    continue
                queries += 1
                pipe.status(net=T("Searching: “{q}”", q=q))
                try:
                    res = fetcher.search(q)
                except Exception as e:
                    if not (isinstance(e, BotBlocked) or is_rate_limit(e) or is_dns_error(e)):
                        raise
                    network_error(q, e)
                    continue
                fresh = []
                batch_ids = set()
                for r in res:
                    vid = r["id"]
                    if vid in batch_ids or vid in tried or vid in hist.seen or basic_filter(r, source=p["source"]):
                        continue
                    batch_ids.add(vid)        # one search response can repeat the same video
                    fresh.append(r)
                log(T("🔎 “{q}”: found {n}, new suitable {k}", q=q, n=len(res), k=len(fresh)))
                if not fresh:
                    empty_streak += 1
                    if long_query:
                        exhausted_queries.add(q)
                        if not expand_query:
                            expand_query = True
                            log(T("🔎 No new suitable records for the exact query — trying extra search hints."))
                    continue
                empty_streak = 0
                rng.shuffle(fresh)            # dig deep into the results, not only the first lines
                if p["rare"]:
                    # least played first; without a counter — the far lines of the results
                    known = sorted([r for r in fresh if r.get("views") is not None], key=lambda r: r["views"])
                    unknown = [r for r in fresh if r.get("views") is None]
                    fresh = known[:4] + unknown[:2] if known else unknown
                pool.extend(fresh[:max(3, limit)])
                continue

            cand = pool.pop(0)
            if cand["id"] in tried or cand["id"] in hist.seen:
                continue                      # recheck queued entries before any network request
            tried.add(cand["id"])
            attempts += 1
            label = f"{cand.get('artist') or '?'} — {cand.get('title') or '?'}"
            pipe.status(net=T("Checking: {label}", label=label))
            if executor:
                client = fetcher.for_track(before_download, lambda: state.stop or cancelled.is_set())
                downloads[executor.submit(fetch_track, client, cand, label)] = label
            else:
                result = fetch_track(fetcher, cand, label)
                if result:
                    pipe.submit(*result)                # the pipeline deletes the file after analysis
    except Stopped:                         # "Stop" during a search — don't wait for the answer
        log(T("⏹ Stopped"))
    finally:
        if executor:
            cancelled.set()
            executor.shutdown(wait=True, cancel_futures=True)
        pipe.finish()
    return sess.finish(pipe.accepted)


def run_local(files: list[tuple[Path, str]], params: dict, root: Path, state: JobState):
    """Cut your own files (vinyl rips etc.) — in parallel. files = [(path, original name)]"""
    p = normalize_params(params)
    sess = Session(root, state, p, "my-files")
    # Atomically claim upload tokens before Stop can make a replacement job visible.
    # A stale request can then neither analyze nor delete another job's source.
    uploads = state.temporary_dir(root) / "uploads"
    uploads.mkdir(parents=True, exist_ok=True)
    claimed = []
    for index, (path, orig) in enumerate(files):
        owned = uploads / f"{index}_{Path(path).name}"
        try:
            Path(path).replace(owned)
        except FileNotFoundError:
            state.log(T("✕ {label}: {e}", label=orig, e="upload is no longer available"))
            continue
        claimed.append((owned, orig))
    files = claimed
    pipe = Pipeline(sess, state, len(files), lenient=True)
    try:
        for i, (path, orig) in enumerate(files):
            if state.stop:
                Path(path).unlink(missing_ok=True)
                continue
            stem = Path(orig).stem
            artist, title = (stem.split(" - ", 1) if " - " in stem else ("", stem))
            track = dict(id=f"local-{i}-{slug(stem, 30)}", title=title.strip() or stem,
                         artist=artist.strip() or T("My file"),
                         album="", year=None, url="", query="", thumb="", local=True)
            pipe.submit(path, track)
    finally:
        pipe.finish()
    if state.stop:
        state.log(T("⏹ Stopped"))
    return sess.finish(pipe.accepted)


def find_source(dig_dir: Path, track: dict) -> Path | None:
    """The source track in the crate folder (old crates have no path in dig.json — search by name)."""
    cands = [dig_dir / track["src"]] if track.get("src") else []
    cands.append(dig_dir / SRC_DIR / (safe_name(f"{track.get('artist')} - {track.get('title')}") + ".mp3"))
    root = dig_dir.resolve()
    for c in cands:
        c = c.resolve()
        if root in c.parents and c.is_file():
            return c
    return None


def run_video(params: dict, root: Path, state: JobState):
    """Analyze one explicitly supplied video with the current loop filters."""
    cand = video_candidate(params["tags"])
    p = normalize_params(dict(params, source=cand["source"]))
    fetcher = Fetcher(state.temporary_dir(root) / "downloads", state.log, p["cookies_browser"],
                      cookie_file=APP_DIR / "cookies.txt", stop=lambda: state.stop, source=p["source"],
                      on_start=state.background_started, on_finish=state.background_finished,
                      secure_dns=p["secure_dns"])
    state.log(f"🔗 {cand['url']}")
    info = fetcher.probe(cand)
    year = None
    if p["year_filter"]:
        ok, year, reason = era_check(cand, info, p["y0"], p["y1"], p["strict_year"])
        if not ok:
            raise RuntimeError(reason)
    track = dict(id=cand["id"], title=info.get("track") or info.get("title") or cand["id"],
                 artist=info.get("artist") or info.get("uploader") or info.get("channel") or "",
                 album=info.get("album") or "", year=year, url=cand["url"], query=cand["url"],
                 thumb=info.get("thumbnail") or "", views=info.get("view_count"), source=p["source"])
    sess = Session(root, state, p, track["title"])
    pipe = Pipeline(sess, state, 1, lenient=True)
    fetcher.on_wait = pipe._check_health
    try:
        pipe.status(net=T("Downloading: {label}", label=track["title"]))
        src = fetcher.download(cand, info)
        if fetcher.found_browser:
            with state.lock:
                state.found_cookies = fetcher.found_browser
        if not state.stop:
            pipe.submit(src, track)
    finally:
        pipe.finish()
    if not pipe.accepted and not state.stop:
        with state.lock:
            state.note = T("No loops found with these settings — details in the log")
    return sess.finish(int(pipe.accepted > 0))


def run_rerun(dig_dir: Path, old: dict, params: dict, root: Path, state: JobState):
    """Re-run an already found record with new settings (pitching/stretching, loop type and length...)."""
    url = old.get("url") or ""
    source = old.get("source") or ("ytshorts" if "/shorts/" in url else
                                   "ytmusic" if "music.youtube.com/" in url else "youtube")
    p = normalize_params(dict(params or {}, source=source))
    track = {k: old.get(k) for k in ("id", "title", "artist", "album", "year", "url", "query", "thumb", "views", "source")}
    track["source"] = p["source"]
    if old.get("local"):
        track["local"] = True
    label = f"{track['artist']} — {track['title']}"
    sess = Session(root, state, p, "rerun " + (track["title"] or "track"))
    log = state.log
    log(T("🔁 Re-running: {label} — {what}, {bars} bar(s), up to {n} loops",
          label=label, what=what_label(p), bars=p["bars"], n=p["n_loops"]))
    pipe = Pipeline(sess, state, 1, lenient=True)
    try:
        src, downloaded = find_source(dig_dir, old), False
        if src is None:
            if old.get("local") or not old.get("url"):
                raise RuntimeError(T("the source file was not kept — drag it into the window again"))
            log(T("   the source isn't in the crate folder — downloading again"))
            pipe.status(net=T("Downloading: {label}", label=label))
            fetcher = Fetcher(state.temporary_dir(root) / "downloads", log, p["cookies_browser"],
                              cookie_file=APP_DIR / "cookies.txt", stop=lambda: state.stop, source=p["source"],
                              on_start=state.background_started, on_finish=state.background_finished,
                              secure_dns=p["secure_dns"])
            fetcher.on_wait = getattr(pipe, "_check_health", None)
            src, downloaded = fetcher.download({"id": old["id"]}), True
            if fetcher.found_browser:
                with state.lock:
                    state.found_cookies = fetcher.found_browser
        if not state.stop:
            pipe.submit(src, track, cleanup=downloaded)   # the source in the crate is not deleted
    except Stopped:
        log(T("⏹ Stopped"))
    except StreamSkipped as e:
        log(f"⏭ {label}: {e}")
    except Exception as e:
        msg = explain_error(e)
        log(f"✕ {label}: {msg}")
        if is_dns_error(e):
            with state.lock:
                state.note = msg
    finally:
        pipe.finish()
    ok = pipe.accepted > 0
    if not ok and not state.stop and not state.note:
        with state.lock:
            state.note = T("No loops found with these settings — details in the log")
    return sess.finish(int(ok))


def write_meta(dig_dir: Path, meta: dict):
    """Write dig.json, credits.txt and MODEL_SAMPLES.txt of the crate."""
    with META_LOCK:
        if dig_dir.resolve() in DELETED_CRATES:
            return
        deleted = DELETED_LOOPS.get(dig_dir.resolve(), set())
        for track in meta["tracks"]:
            track["loops"][:] = [loop for loop in track["loops"] if loop["name"] not in deleted]
        meta["tracks"][:] = [track for track in meta["tracks"] if track["loops"]]
        _write_meta(dig_dir, meta)


def _write_meta(dig_dir: Path, meta: dict):
    with META_LOCK:
        path = dig_dir / "dig.json"
        try:
            saved = json.loads(path.read_text("utf8"))
        except (OSError, ValueError):
            saved = {}
        favorites = {l["name"]: l for t in saved.get("tracks", []) for l in t["loops"]}
        for t in meta["tracks"]:
            for l in t["loops"]:
                old = favorites.get(l["name"], {})
                for field in ("fav", "fav_files"):
                    if field in old:
                        l[field] = old[field]
        path.write_text(json.dumps(meta, ensure_ascii=False, indent=1), "utf8")
    lines = [T("YTDigger — where the loops come from (useful for sample clearance)"), ""]
    for t in meta["tracks"]:
        lines.append(f"{t['artist']} — {t['title']}" + (f" ({t['year']})" if t.get("year") else ""))
        lines.append(f"  {t['url']}")
        for l in t["loops"]:
            a, b = l["src_start"], l["src_end"]
            how = (T("original tempo {bpm}, stretch {pct:+.1f}%", bpm=l["real_bpm"], pct=l["stretch_pct"])
                   if l.get("real_bpm") else T("no grid, cut exactly to tempo"))
            extras = T(" (with extras)") if l.get("mixed") else ""
            kind = (f", {T(iso.KIND_LABEL[l['kind']])}{extras}"
                    if l.get("kind") else "")
            lines.append(f"  {l['name']}: {int(a // 60)}:{a % 60:05.2f}–{int(b // 60)}:{b % 60:05.2f}, "
                         + T("{bars} bar(s)", bars=f"{l['bars']:g}") + f", {how}{kind}")
        lines.append("")
    (dig_dir / "credits.txt").write_text("\n".join(lines), "utf8")
    params = meta.get("params") or {}
    mono = params.get("formats") in ("both", "mono")
    file_label, bars_label, steps_label, key_label = T("File"), T("Bars"), T("Steps"), T("Key")
    ms = [T("How to play these loops on the Elektron Model:Samples"), "",
          (T("1. Transfer the files from the ModelSamples_mono16 folder with Elektron Transfer.") if mono else
           T("1. Transfer the files from the Stereo_24bit folder with Elektron Transfer (it converts "
             "to mono itself).")),
          T("2. Pattern tempo = the number in the file name (Gmaj90Name1 -> 90 BPM)."),
          T("3. Track Length = the number of steps from the table below, trig on step 1."),
          T("   The loop restarts every cycle, so it never drifts."),
          T("4. Chops: the loops are exactly bar-length, so the START knob splits them evenly:"),
          T("   0, 16, 32, 48, 64, 80, 96, 112 ≈ eighths of the loop. Put different START values on"),
          T("   different steps (parameter locks) — you get re-chopping, like on an MPC."),
          T("5. Loops with the same or a neighbouring Camelot number (8A, 8B, 7A, 9A) sound good together."),
          T("6. If there are more than 64 steps, set the track SCALE to 1/2X and halve the length."),
          *([T("7. The files are sorted into folders: ModelSamples_mono16/<key>/<BPM>/ —"),
             T("   transfer the whole folder and find loops on the device by key and tempo.")]
            if mono and params.get("sort_ms") else []), "",
          f"{file_label:<34}{'BPM':>5}{bars_label:>9}{steps_label:>7}  {key_label:<8} Camelot"]
    for t in meta["tracks"]:
        for l in t["loops"]:
            ms.append(f"{l['name']:<34}{l['bpm']:>5}{l['bars']:>9g}{l['steps']:>7}  {l['key']:<8} {l['camelot']}")
    (dig_dir / "MODEL_SAMPLES.txt").write_text("\n".join(ms), "utf8")
