"""Video metadata and remote section downloads for the download dialog."""
from __future__ import annotations

import math
import re
from pathlib import Path

from . import dsp
from .sources import Fetcher, video_candidate


class DownloadProgress:
    def __init__(self, directory: Path):
        self.ffmpeg_log = directory / "ffmpeg-progress.txt"
        self.state = ("downloading", None, None)

    def update(self, event: dict):
        if event["status"] == "downloading":
            total = event.get("total_bytes") or event.get("total_bytes_estimate")
            fraction = event.get("downloaded_bytes", 0) / total if total else None
            self.state = ("downloading", fraction, None)

    def postprocess(self, event: dict):
        if event["status"] == "started":
            self.state = ("processing", None, None)

    def snapshot(self) -> dict:
        stage, fraction, seconds = self.state
        if seconds:
            try:
                with self.ffmpeg_log.open("rb") as f:
                    f.seek(0, 2)
                    f.seek(max(0, f.tell() - 4096))
                    timestamps = re.findall(rb"(?:^|\n)out_time_us=(-?\d+)\r?\n", f.read())
                if timestamps:
                    fraction = int(timestamps[-1]) / (seconds * 1_000_000)
            except OSError:
                pass
        return dict(stage=stage, fraction=None if fraction is None else max(0, min(.99, fraction)))


def available_ffmpeg() -> str | None:
    try:
        return dsp.ffmpeg_exe()
    except RuntimeError:
        return None


def fetcher(params: dict, directory: Path) -> Fetcher:
    return Fetcher(directory, lambda _: None, params.get("cookies_browser"),
                   cookie_file=Path(__file__).resolve().parent.parent / "cookies.txt",
                   secure_dns=bool(params.get("secure_dns")), source="youtube")


def mp4_heights(info: dict, ffmpeg: bool) -> list[int]:
    formats = info.get("formats") or []
    separate = ffmpeg and any(f.get("ext") == "m4a" and f.get("vcodec") == "none"
                              and f.get("acodec") not in (None, "none") for f in formats)
    return sorted({f["height"] for f in formats if f.get("ext") == "mp4" and f.get("height")
                   and f.get("vcodec") not in (None, "none") and (separate or f.get("acodec") not in (None, "none"))},
                  reverse=True)


def metadata(url: str, params: dict, directory: Path) -> dict:
    cand = video_candidate(url)
    if not cand:
        raise ValueError("videoUrlInvalid")
    info = fetcher(params, directory).probe(cand)
    duration = float(info.get("duration") or 0)
    if not math.isfinite(duration) or duration <= 0:
        raise ValueError("videoDurationUnknown")
    ffmpeg = bool(available_ffmpeg())
    return dict(title=info.get("title") or cand["id"], duration=duration, ffmpeg=ffmpeg,
                qualities=mp4_heights(info, ffmpeg))


def download(url: str, params: dict, directory: Path, media_format: str, start, end, *,
             quality=None, progress: DownloadProgress | None = None) -> tuple[Path, str]:
    import yt_dlp
    from yt_dlp.postprocessor.ffmpeg import FFmpegPostProcessor
    from yt_dlp.utils import download_range_func

    cand = video_candidate(url)
    if not cand:
        raise ValueError("videoUrlInvalid")
    if media_format not in ("mp4", "mp3"):
        raise ValueError("videoFormatInvalid")
    try:
        start, end = float(start), float(end)
    except (TypeError, ValueError):
        raise ValueError("videoRangeInvalid") from None
    if not all(map(math.isfinite, (start, end))) or start < 0 or end <= start:
        raise ValueError("videoRangeInvalid")
    client = fetcher(params, directory)

    def perform():
        info = client._probe(cand)
        duration = float(info.get("duration") or 0)
        if not math.isfinite(duration) or duration <= 0:
            raise ValueError("videoDurationUnknown")
        if start >= duration or end > duration + .1:
            raise ValueError("videoRangeInvalid")
        clip = start > 0 or end < duration - .05
        ffmpeg = available_ffmpeg()
        if not ffmpeg and (clip or media_format == "mp3"):
            raise ValueError("videoNeedsFfmpeg")
        heights = mp4_heights(info, bool(ffmpeg))
        height = heights[0] if heights else None
        if media_format == "mp4" and quality is not None:
            if type(quality) is not int or quality not in heights:
                raise ValueError("videoQualityInvalid")
            height = quality
        resolution = f"[height={height}]" if height else ""
        media_selector = "best[ext=mp4]" + resolution
        if media_format == "mp3":
            media_selector = "bestaudio/best"
        elif ffmpeg:
            media_selector = f"bestvideo[ext=mp4]{resolution}+bestaudio[ext=m4a]/{media_selector}"
        opts = client._opts(outtmpl=str(directory / "media.%(ext)s"), windowsfilenames=True,
                            format=media_selector, format_sort=["res", "vcodec:h264"], merge_output_format="mp4",
                            concurrent_fragment_downloads=2, sleep_interval=0, max_sleep_interval=0)
        if progress:
            progress.ffmpeg_log.unlink(missing_ok=True)
            progress.state = ("downloading", None, min(end, duration) - start if clip else None)
            opts["progress_hooks"] = [client._hook, progress.update]
            opts["postprocessor_hooks"] = [progress.postprocess]
        if clip:
            # yt-dlp selects FFmpegFD and passes -ss/-t before the remote inputs.
            # Only the chosen interval is fetched. There is no full-video fallback.
            opts.update(download_ranges=download_range_func(None, [(start, min(end, duration))]),
                        force_keyframes_at_cuts=True)
            ffmpeg_args = ["-preset", "veryfast"] if media_format == "mp4" else []
            if progress:
                ffmpeg_args += ["-progress", str(progress.ffmpeg_log)]
            opts["external_downloader_args"] = {"ffmpeg_o": ffmpeg_args}
        if media_format == "mp3":
            opts["postprocessors"] = [dict(key="FFmpegExtractAudio", preferredcodec="mp3", preferredquality="192")]
        # Match yt-dlp's CLI context so its section-downloader availability check
        # also recognizes a bundled executable outside PATH.
        location = FFmpegPostProcessor._ffmpeg_location
        token = location.set(ffmpeg)
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                ydl.process_ie_result(info, download=True)
        finally:
            location.reset(token)
        path = directory / f"media.{media_format}"
        if not path.is_file():
            raise RuntimeError("videoDownloadFailed")
        title = str(info.get("title") or cand["id"])
        from yt_dlp.utils import sanitize_filename
        name = sanitize_filename(title, restricted=False)[:140].strip(" .") or cand["id"]
        if clip:
            name += f"_{start:g}-{end:g}"
        return path, f"{name}.{media_format}"

    return client._run(lambda: client._with_cookie_fallback(perform))
