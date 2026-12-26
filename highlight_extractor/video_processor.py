"""
Video Processor - Handles video loading, clip creation, and rendering
"""

import json
import logging
import re
import os
import subprocess
import threading
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import List, Optional, Tuple
import numpy as np
from tqdm import tqdm

from pipeline_progress import progress

_MOVIEPY_LOCK = threading.Lock()  # the MoviePy reader is shared and not thread-safe
_AUDIO_PROBE_FALLBACK_LOCK = threading.Lock()
_UNPROBED = object()


def _parse_float(value) -> Optional[float]:
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.upper() == "N/A":
        return None
    try:
        parsed = float(text)
    except ValueError:
        return None
    return parsed if parsed == parsed else None  # reject NaN


def probe_audio_stream_span(video_path: Path) -> Optional[Tuple[float, float]]:
    """Return (start_s, end_s) covered by audio stream 0, (0.0, 0.0) when the file has no
    audio stream, or None when ffprobe cannot determine the audio span."""
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-select_streams",
        "a:0",
        "-show_entries",
        "stream=start_time,duration:format=duration",
        "-of",
        "json",
        str(video_path),
    ]
    try:
        payload = json.loads(subprocess.check_output(cmd, text=True))
    except (OSError, subprocess.CalledProcessError, ValueError):
        return None
    streams = payload.get("streams") or []
    if not streams:
        return (0.0, 0.0)
    stream = streams[0]
    start = _parse_float(stream.get("start_time")) or 0.0
    duration = _parse_float(stream.get("duration"))
    if duration is None:
        duration = _parse_float((payload.get("format") or {}).get("duration"))
    if duration is None:
        return None
    return (start, max(start, start + duration))


def audio_span_covers(
    span: Optional[Tuple[float, float]],
    start_time: float,
    duration: float,
    *,
    tolerance: float = 0.05,
) -> bool:
    """True when the probed audio span covers [start_time, start_time + duration] (or span is unknown)."""
    if span is None:
        return True
    a_start, a_end = span
    if a_end <= a_start:
        return False
    clip_start = float(start_time)
    clip_end = clip_start + float(duration)
    return clip_start >= a_start - tolerance and clip_end <= a_end + tolerance


def source_audio_covers(
    video_path: Path,
    start_time: float,
    duration: float,
    *,
    tolerance: float = 0.05,
) -> bool:
    """True when video_path's audio stream covers the requested clip window (or cannot be probed)."""
    return audio_span_covers(
        probe_audio_stream_span(video_path),
        start_time,
        duration,
        tolerance=tolerance,
    )

try:
    from moviepy import VideoFileClip, concatenate_videoclips, TextClip, CompositeVideoClip
except ImportError:
    from moviepy.editor import VideoFileClip, concatenate_videoclips, TextClip, CompositeVideoClip

logger = logging.getLogger(__name__)


def _sanitize_filename_token(value: str, *, fallback: str, limit: int = 40) -> str:
    normalized = unicodedata.normalize("NFKD", str(value or ""))
    ascii_value = normalized.encode("ascii", "ignore").decode("ascii").lower()
    ascii_value = re.sub(r"[^a-z0-9]+", "-", ascii_value).strip("-")
    if not ascii_value:
        ascii_value = fallback
    return ascii_value[:limit].strip("-") or fallback


def _event_clip_filename(event: dict, *, index: int) -> str:
    event_type = str(event.get("type") or "event").strip().lower()
    period = int(event.get("period") or 0)
    time_token = re.sub(r"[^0-9-]+", "", str(event.get("time") or "0:00").strip().replace(":", "-")) or "0-00"
    team = _sanitize_filename_token(str(event.get("team") or "team"), fallback="team")

    parts = [f"{int(index):02d}", event_type or "event", f"p{period}", time_token, team]

    if event_type == "goal":
        scorer = _sanitize_filename_token(str(event.get("scorer") or "unknown-scorer"), fallback="unknown-scorer")
        parts.append(scorer)
        assist1 = str(event.get("assist1") or "").strip()
        assist2 = str(event.get("assist2") or "").strip()
        special = str(event.get("special") or "").strip().lower()
        if assist1:
            parts.append(f"a1-{_sanitize_filename_token(assist1, fallback='assist1')}")
        if assist2:
            parts.append(f"a2-{_sanitize_filename_token(assist2, fallback='assist2')}")
        if special:
            parts.append(_sanitize_filename_token(special, fallback=special, limit=12))
    elif event_type == "penalty":
        player = event.get("player")
        if isinstance(player, dict):
            player = player.get("name")
        parts.append(_sanitize_filename_token(str(player or "unknown-player"), fallback="unknown-player"))
        infraction = str(event.get("infraction") or "").strip()
        if infraction:
            parts.append(_sanitize_filename_token(infraction, fallback="penalty", limit=28))

    return "_".join(parts) + ".mp4"


class _WrittenClipHandle:
    """Minimal closeable handle for ffmpeg-written clips."""

    def close(self) -> None:
        return None


class VideoProcessor:
    """Handles all video-related operations"""

    def __init__(self, video_path: Path, config):
        """
        Initialize VideoProcessor

        Args:
            video_path: Path to video file
            config: Configuration module
        """
        self.video_path = video_path
        self.config = config
        self.video_clip: Optional[VideoFileClip] = None
        self.duration: float = 0.0
        self.fps: float = 0.0
        self._audio_span = _UNPROBED
        self._audio_probe_lock = threading.Lock()

    def load_video(self) -> bool:
        """
        Load video file

        Returns:
            True if successful, False otherwise
        """
        try:
            logger.info(f"Loading video: {self.video_path}")
            try:
                self.video_clip = VideoFileClip(str(self.video_path))
            except Exception as exc:
                # Some downloaded transport streams omit enough front-of-file metadata
                # that MoviePy's fast probe path cannot infer duration/size. Falling
                # back to a full decode probe is slower, but it keeps the pipeline
                # working for otherwise decodable files.
                logger.warning(
                    "Fast video probe failed for %s; retrying with full decode probe: %s",
                    self.video_path,
                    exc,
                )
                self.video_clip = VideoFileClip(str(self.video_path), decode_file=True)

            self.duration = self.video_clip.duration
            self.fps = self.video_clip.fps

            logger.info(f"Video loaded: {self.duration:.1f}s @ {self.fps:.1f} FPS")
            return True

        except Exception as e:
            logger.error(f"Failed to load video: {e}")
            return False

    def get_frame_at_time(self, time_seconds: float) -> Optional[np.ndarray]:
        """
        Extract a single frame at specified time

        Args:
            time_seconds: Time in seconds

        Returns:
            Frame as numpy array (RGB) or None if failed
        """
        if self.video_clip is None:
            logger.error("No video loaded")
            return None

        try:
            # Ensure time is within bounds
            time_seconds = max(0, min(time_seconds, self.duration))
            frame = self.video_clip.get_frame(time_seconds)
            return frame

        except Exception as e:
            logger.error(f"Failed to get frame at {time_seconds}s: {e}")
            return None

    def create_clip(
        self,
        start_time: float,
        end_time: float,
        output_path: Optional[Path] = None,
        overlay_config: Optional[dict] = None
    ) -> Optional[VideoFileClip]:
        """
        Create a video clip between start and end times with optional text overlay.

        Args:
            start_time: Start time in seconds
            end_time: End time in seconds
            output_path: Optional path to save clip
            overlay_config: Optional overlay configuration dict with:
                - scorer_name: Name to display
                - is_power_play: Add "PP" suffix
                - is_short_handed: Add "SH" suffix
                - is_penalty: True if this is a penalty clip
                - infraction: Penalty infraction text
                - minutes: Penalty minutes

        Returns:
            VideoFileClip object or None if failed
        """
        if self.video_clip is None:
            logger.error("No video loaded")
            return None

        try:
            # Ensure times are within bounds
            start_time = max(0, min(start_time, self.duration))
            end_time = max(start_time, min(end_time, self.duration))
            apply_overlay = bool(overlay_config) and getattr(self.config, 'OVERLAY_ENABLED', True)

            logger.debug(f"Creating clip: {start_time:.1f}s - {end_time:.1f}s")

            # Fast path: when no overlay is needed, cut directly from the source video with ffmpeg.
            if output_path and not apply_overlay:
                self._write_source_segment(start_time, end_time, output_path)
                return _WrittenClipHandle()

            # Overlay fast path (amherst-display#48): the name is rendered once to a PNG with the
            # same TextClip settings and composited by ffmpeg, instead of MoviePy compositing every
            # frame in Python (~105 s a goal clip on 2026-11-07). Any failure takes the MoviePy path.
            if output_path and apply_overlay and os.environ.get("CLIP_OVERLAY_FFMPEG", "1") != "0":
                text = self._overlay_text(overlay_config)
                if text is None:
                    self._write_source_segment(start_time, end_time, output_path)
                    return _WrittenClipHandle()
                try:
                    png = output_path.with_name(f".{output_path.stem}.overlay.png")
                    self._render_overlay_png(text, png)
                    try:
                        dur = min(float(getattr(self.config, 'OVERLAY_DURATION_SECONDS', 5.0)), end_time - start_time)
                        self._write_source_segment(start_time, end_time, output_path, overlay_png=png, overlay_seconds=dur)
                    finally:
                        png.unlink(missing_ok=True)
                    logger.debug(f"Added overlay (ffmpeg): '{text}'")
                    return _WrittenClipHandle()
                except Exception as exc:  # noqa: BLE001
                    if isinstance(exc.__cause__, subprocess.CalledProcessError) and exc.__cause__.returncode < 0:
                        raise
                    logger.warning(f"ffmpeg overlay path failed ({exc}); using MoviePy")

            with _MOVIEPY_LOCK:
                # Create subclip
                clip = self.video_clip.subclipped(start_time, end_time)

                # Add overlay if configured
                if apply_overlay:
                    clip = self._add_overlay(clip, overlay_config)

                # Save if output path provided
                if output_path:
                    self._write_video(clip, output_path)

            return clip

        except Exception as e:
            logger.error(f"Failed to create clip: {e}")
            return None

    def _audio_stream_span(self) -> Optional[Tuple[float, float]]:
        """Cached (start_s, end_s) for audio stream 0, (0.0, 0.0) if absent, or None if unknown."""
        cached = getattr(self, "_audio_span", _UNPROBED)
        if cached is not _UNPROBED:
            return cached
        lock = getattr(self, "_audio_probe_lock", _AUDIO_PROBE_FALLBACK_LOCK)
        with lock:
            cached = getattr(self, "_audio_span", _UNPROBED)
            if cached is not _UNPROBED:
                return cached
            span = probe_audio_stream_span(self.video_path)
            self._audio_span = span
            return span

    def _source_audio_covers(self, start_time: float, duration: float) -> bool:
        """True when source audio stream 0 covers [start_time, start_time + duration]."""
        return audio_span_covers(self._audio_stream_span(), start_time, duration)

    def _write_source_segment(self, start_time: float, end_time: float, output_path: Path,
                              overlay_png: Optional[Path] = None, overlay_seconds: float = 0.0) -> None:
        """Cut and encode a source segment directly with ffmpeg, optionally with the name overlay PNG
        in the lower third (x 40, 60 px above the bottom, the first overlay_seconds) like _add_overlay."""
        output_path.parent.mkdir(parents=True, exist_ok=True)

        duration = max(0.05, float(end_time) - float(start_time))
        codec = getattr(self.config, 'OUTPUT_CODEC', 'libx264')
        preset = getattr(self.config, 'OUTPUT_PRESET', 'medium')
        audio_codec = getattr(self.config, 'OUTPUT_AUDIO_CODEC', 'aac')
        audio_bitrate = getattr(self.config, 'OUTPUT_AUDIO_BITRATE', None)
        audio_fps = getattr(self.config, 'OUTPUT_AUDIO_SAMPLE_RATE', 44100)
        pixel_format = getattr(self.config, 'OUTPUT_PIXEL_FORMAT', None)
        threads = getattr(self.config, 'OUTPUT_THREADS', None)
        crf = getattr(self.config, 'OUTPUT_CRF', None)
        silence = not self._source_audio_covers(start_time, duration)
        sample_rate = int(audio_fps or 48000)

        cmd = [
            'ffmpeg',
            '-y',
            '-ss',
            f'{float(start_time):.3f}',
            '-t',
            f'{duration:.3f}',
            '-i',
            str(self.video_path),
        ]
        if overlay_png is not None:
            cmd += ['-i', str(overlay_png)]
        if silence:
            cmd += [
                '-f',
                'lavfi',
                '-t',
                f'{duration:.3f}',
                '-i',
                f'anullsrc=channel_layout=stereo:sample_rate={sample_rate}',
            ]
        if overlay_png is not None:
            cmd += [
                '-filter_complex',
                f"[0:v:0][1:v]overlay=40:H-h-60:enable='lt(t,{float(overlay_seconds):.3f})'[v]",
                '-map',
                '[v]',
            ]
        else:
            cmd += ['-map', '0:v:0']
        if silence:
            audio_index = 2 if overlay_png is not None else 1
            cmd += ['-map', f'{audio_index}:a:0', '-shortest']
        else:
            cmd += ['-map', '0:a?']
        cmd += [
            '-c:v',
            str(codec),
            '-preset',
            str(preset),
        ]
        if crf is not None and str(codec).lower() in {'libx264', 'libx265'}:
            cmd += ['-crf', str(crf)]
        if audio_codec:
            cmd += ['-c:a', str(audio_codec)]
        if audio_bitrate:
            cmd += ['-b:a', str(audio_bitrate)]
        if audio_fps:
            cmd += ['-ar', str(audio_fps)]
        if pixel_format:
            cmd += ['-pix_fmt', str(pixel_format)]
        if threads:
            cmd += ['-threads', str(threads)]
        cmd += [
            '-movflags',
            '+faststart',
            '-avoid_negative_ts',
            'make_zero',
            str(output_path),
        ]

        try:
            subprocess.run(cmd, check=True, capture_output=True, text=True)
            logger.debug(f"Source segment written to {output_path}")
        except subprocess.CalledProcessError as exc:
            output_path.unlink(missing_ok=True)
            stderr = (exc.stderr or '').strip()
            raise RuntimeError(stderr or f"ffmpeg failed for {output_path}") from exc

    def _probe_stream_metadata(self, clip_path: Path) -> dict:
        """Return basic ffprobe metadata for a clip."""
        cmd = [
            'ffprobe',
            '-v',
            'error',
            '-show_entries',
            'stream=codec_type,width,height,r_frame_rate,pix_fmt',
            '-of',
            'json',
            str(clip_path),
        ]
        try:
            payload = json.loads(subprocess.check_output(cmd, text=True))
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(f"ffprobe failed for {clip_path}") from exc
        streams = payload.get('streams') or []
        if not streams:
            raise RuntimeError(f"No streams found in {clip_path}")
        return {
            stream.get('codec_type') or f'unknown-{idx}': stream
            for idx, stream in enumerate(streams)
        }

    def _write_concat_reel_ffmpeg(self, clip_paths: List[Path], output_path: Path) -> None:
        """Stitch clips with a single ffmpeg concat filter and one final encode."""
        if not clip_paths:
            raise RuntimeError("No clips provided for concat reel")

        output_path.parent.mkdir(parents=True, exist_ok=True)
        temp_output = output_path.with_name(f"{output_path.stem}.tmp{output_path.suffix}")
        if temp_output.exists():
            temp_output.unlink()

        first_streams = self._probe_stream_metadata(clip_paths[0])
        video_stream = first_streams.get('video') or {}
        width = int(video_stream.get('width') or 1920)
        height = int(video_stream.get('height') or 1080)
        target_fps = str(video_stream.get('r_frame_rate') or '30000/1001')

        codec = getattr(self.config, 'OUTPUT_CODEC', 'libx264')
        preset = getattr(self.config, 'OUTPUT_PRESET', 'medium')
        audio_codec = getattr(self.config, 'OUTPUT_AUDIO_CODEC', 'aac')
        audio_bitrate = getattr(self.config, 'OUTPUT_AUDIO_BITRATE', None)
        audio_fps = getattr(self.config, 'OUTPUT_AUDIO_SAMPLE_RATE', 44100)
        pixel_format = getattr(self.config, 'OUTPUT_PIXEL_FORMAT', 'yuv420p') or 'yuv420p'
        threads = getattr(self.config, 'OUTPUT_THREADS', None)
        crf = getattr(self.config, 'OUTPUT_CRF', None)

        cmd = ['ffmpeg', '-hide_banner', '-y']
        filter_parts: List[str] = []
        concat_inputs: List[str] = []

        for idx, clip_path in enumerate(clip_paths):
            cmd += ['-i', str(clip_path)]
            streams = self._probe_stream_metadata(clip_path)
            if 'audio' not in streams:
                raise RuntimeError(f"Clip is missing audio stream: {clip_path}")
            filter_parts.append(
                f'[{idx}:v:0]'
                f'scale={width}:{height}:force_original_aspect_ratio=decrease,'
                f'pad={width}:{height}:(ow-iw)/2:(oh-ih)/2:color=black,'
                f'setsar=1,'
                f'fps={target_fps},'
                f'format={pixel_format}'
                f'[v{idx}]'
            )
            filter_parts.append(
                f'[{idx}:a:0]'
                f'aresample={int(audio_fps)},'
                f'aformat=sample_fmts=fltp:channel_layouts=stereo'
                f'[a{idx}]'
            )
            concat_inputs.extend([f'[v{idx}]', f'[a{idx}]'])

        filter_parts.append(
            ''.join(concat_inputs) + f'concat=n={len(clip_paths)}:v=1:a=1[vout][aout]'
        )

        cmd += [
            '-filter_complex',
            ';'.join(filter_parts),
            '-map',
            '[vout]',
            '-map',
            '[aout]',
            '-c:v',
            str(codec),
            '-preset',
            str(preset),
        ]
        if crf is not None and str(codec).lower() in {'libx264', 'libx265'}:
            cmd += ['-crf', str(crf)]
        if audio_codec:
            cmd += ['-c:a', str(audio_codec)]
        if audio_bitrate:
            cmd += ['-b:a', str(audio_bitrate)]
        if audio_fps:
            cmd += ['-ar', str(audio_fps)]
        if pixel_format:
            cmd += ['-pix_fmt', str(pixel_format)]
        if threads:
            cmd += ['-threads', str(threads)]
        cmd += [
            '-movflags',
            '+faststart',
            str(temp_output),
        ]

        try:
            subprocess.run(cmd, check=True, capture_output=True, text=True)
        except subprocess.CalledProcessError as exc:
            stderr = (exc.stderr or '').strip()
            if temp_output.exists():
                temp_output.unlink(missing_ok=True)
            raise RuntimeError(stderr or f"ffmpeg concat failed for {output_path}") from exc

        temp_output.replace(output_path)

    @staticmethod
    def _overlay_text(overlay_config: dict) -> Optional[str]:
        """The lower-third text for a clip, or None when the clip gets no overlay."""
        if overlay_config.get('is_penalty'):
            player = overlay_config.get('player_name', 'Unknown')
            infraction = overlay_config.get('infraction', '')
            minutes = overlay_config.get('minutes', 2)
            return f"{player} - {infraction} ({minutes} min)"
        scorer = overlay_config.get('scorer_name', '')
        if not scorer:
            return None
        suffix = ''
        if overlay_config.get('is_power_play'):
            suffix = ' PP'
        elif overlay_config.get('is_short_handed'):
            suffix = ' SH'
        elif overlay_config.get('is_empty_net'):
            suffix = ' EN'
        return f"{scorer}{suffix}"

    def _text_clip(self, text: str):
        return TextClip(
            text=text,
            font_size=getattr(self.config, 'OVERLAY_FONT_SIZE', 42),
            color='white',
            font=getattr(self.config, 'OVERLAY_FONT', 'Arial-Bold'),
            stroke_color='black',
            stroke_width=2,
        )

    def _render_overlay_png(self, text: str, dest: Path) -> Path:
        """The overlay text as an RGBA PNG, rendered by the same TextClip _add_overlay uses."""
        from PIL import Image

        txt = self._text_clip(text)
        try:
            rgb = np.asarray(txt.get_frame(0))[:, :, :3].astype(np.uint8)
            if txt.mask is not None:
                alpha = (np.clip(np.asarray(txt.mask.get_frame(0)), 0, 1) * 255).round().astype(np.uint8)
            else:
                alpha = np.full(rgb.shape[:2], 255, np.uint8)
        finally:
            txt.close()
        dest.parent.mkdir(parents=True, exist_ok=True)
        Image.fromarray(np.dstack([rgb, alpha])).save(dest)
        return dest

    def _add_overlay(self, clip: VideoFileClip, overlay_config: dict) -> VideoFileClip:
        """
        Add text overlay to a clip.

        Args:
            clip: The video clip
            overlay_config: Overlay configuration

        Returns:
            Clip with overlay composited
        """
        try:
            display_text = self._overlay_text(overlay_config)
            if display_text is None:
                return clip  # No overlay if no scorer name
            duration = getattr(self.config, 'OVERLAY_DURATION_SECONDS', 5.0)

            # Limit overlay duration to clip duration
            overlay_duration = min(duration, clip.duration)

            txt_clip = self._text_clip(display_text)

            # Position in lower-third area with margin
            margin_x = 40
            margin_y = 60

            txt_clip = (txt_clip
                        .with_position((margin_x, clip.h - txt_clip.h - margin_y))
                        .with_duration(overlay_duration))

            # Composite overlay onto clip
            result = CompositeVideoClip([clip, txt_clip])

            logger.debug(f"Added overlay: '{display_text}'")
            return result

        except Exception as e:
            logger.warning(f"Failed to add overlay, returning clip without: {e}")
            return clip

    def _build_overlay_config(self, event: dict) -> Optional[dict]:
        """
        Build overlay configuration from event data.

        Args:
            event: Event dictionary

        Returns:
            Overlay config dict or None if no overlay needed
        """
        event_type = event.get('type', '').lower()

        if event_type == 'goal':
            # Extract scorer name
            scorer = event.get('scorer', {})
            if isinstance(scorer, dict):
                scorer_name = scorer.get('name', '')
            else:
                scorer_name = str(scorer) if scorer else ''

            if not scorer_name:
                return None

            return {
                'scorer_name': scorer_name,
                'is_power_play': event.get('power_play', False),
                'is_short_handed': event.get('short_handed', False),
                'is_empty_net': event.get('empty_net', False)
            }

        elif event_type == 'penalty':
            player = event.get('player', {})
            if isinstance(player, dict):
                player_name = player.get('name', 'Unknown')
            else:
                player_name = str(player) if player else 'Unknown'

            return {
                'is_penalty': True,
                'player_name': player_name,
                'infraction': event.get('infraction', ''),
                'minutes': event.get('minutes', 2)
            }

        return None

    def create_highlight_clips(
        self,
        events: List[dict],
        clips_dir: Path,
        before_seconds: float = 8.0,
        after_seconds: float = 6.0
    ) -> List[Tuple[dict, Path]]:
        """
        Create highlight clips for each event

        Args:
            events: List of event dictionaries with 'video_time' key
            clips_dir: Directory to save clips
            before_seconds: Seconds to include before event
            after_seconds: Seconds to include after event

        Returns:
            List of tuples (event, clip_path)
        """
        if self.video_clip is None:
            logger.error("No video loaded")
            return []

        # Clips are independent ffmpeg encodes: CLIP_WORKERS of them at once (amherst-display#48).
        # The MoviePy fallback path is not thread-safe, so it stays serial (CLIP_WORKERS=1).
        workers = max(1, int(os.environ.get("CLIP_WORKERS", "3") or 3))
        if os.environ.get("CLIP_OVERLAY_FFMPEG", "1") == "0":
            workers = 1
        progress.set_total(len(events))
        progress_bar = tqdm(total=len(events), desc="Creating Clips", unit="clip", ncols=100)
        lock = threading.Lock()

        def make(item):
            i, event = item
            try:
                video_time = event.get('video_time')
                if video_time is None:
                    logger.warning(f"Event {i} missing video_time")
                    return None
                event_before = float(event.get('before_seconds', before_seconds))
                event_after = float(event.get('after_seconds', after_seconds))
                start_time = max(0, video_time - event_before)
                end_time = min(self.duration, video_time + event_after)
                clip_filename = _event_clip_filename(event, index=i)
                clip_path = clips_dir / clip_filename
                overlay_config = self._build_overlay_config(event)
                logger.debug(f"Creating clip {i}/{len(events)}: {clip_filename}")
                clip = self.create_clip(start_time, end_time, clip_path, overlay_config)
                if clip:
                    clip.close()
                    return (event, clip_path)
                return None
            except Exception as e:
                logger.error(f"Failed to create clip {i}: {e}")
                return None
            finally:
                with lock:
                    progress_bar.update(1)
                progress.tick(detail=f"clip {i}/{len(events)}")

        items = list(enumerate(events, 1))
        if workers > 1:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                results = list(pool.map(make, items))
        else:
            results = [make(it) for it in items]
        created_clips = [r for r in results if r is not None]
        progress_bar.close()

        logger.info(f"Created {len(created_clips)}/{len(events)} highlight clips")
        return created_clips

    def create_highlights_reel(
        self,
        clip_paths: List[Path],
        output_path: Path,
        max_clips: Optional[int] = None
    ) -> bool:
        """
        Concatenate multiple clips into a single highlights reel

        Args:
            clip_paths: List of clip file paths
            output_path: Path for final highlights video
            max_clips: Maximum number of clips to include (None for all)

        Returns:
            True if successful, False otherwise
        """
        if not clip_paths:
            logger.warning("No clips provided for highlights reel")
            return False

        try:
            # Limit number of clips if specified
            if max_clips:
                clip_paths = clip_paths[:max_clips]

            logger.info(f"Creating highlights reel from {len(clip_paths)} clips")

            try:
                self._write_concat_reel_ffmpeg(clip_paths, output_path)
                logger.info(f"✅ Highlights reel created: {output_path}")
                return True
            except Exception as exc:
                if isinstance(exc.__cause__, subprocess.CalledProcessError) and exc.__cause__.returncode < 0:
                    raise
                logger.warning(
                    "ffmpeg concat reel path failed for %s; falling back to MoviePy: %s",
                    output_path,
                    exc,
                )

            # Load all clips with progress bar
            clips = []
            progress_bar = tqdm(
                clip_paths,
                desc="Loading Clips",
                unit="clip",
                ncols=100
            )

            for clip_path in progress_bar:
                try:
                    progress_bar.set_postfix({'file': clip_path.name[:30]})
                    clip = VideoFileClip(str(clip_path))
                    clips.append(clip)
                except Exception as e:
                    logger.warning(f"Failed to load clip {clip_path}: {e}")
                    progress_bar.set_postfix({'status': 'error'})

            progress_bar.close()

            if not clips:
                logger.error("No clips could be loaded")
                return False

            # Concatenate clips
            logger.info("Concatenating clips...")
            final_clip = concatenate_videoclips(clips, method="compose")

            # Write final video
            logger.info(f"Writing highlights reel to {output_path}")
            self._write_video(final_clip, output_path)

            # Cleanup
            final_clip.close()
            for clip in clips:
                clip.close()

            logger.info(f"✅ Highlights reel created: {output_path}")
            return True

        except Exception as e:
            logger.error(f"Failed to create highlights reel: {e}")
            return False

    def _write_video(self, clip: VideoFileClip, output_path: Path):
        """
        Write video clip to file with proper codec settings

        Args:
            clip: VideoFileClip object
            output_path: Output file path
        """
        try:
            # Ensure parent directory exists
            output_path.parent.mkdir(parents=True, exist_ok=True)

            # Write video with codec settings from config (MoviePy -> ffmpeg)
            codec = getattr(self.config, 'OUTPUT_CODEC', 'libx264')
            preset = getattr(self.config, 'OUTPUT_PRESET', 'medium')
            audio_codec = getattr(self.config, 'OUTPUT_AUDIO_CODEC', 'aac')
            audio_bitrate = getattr(self.config, 'OUTPUT_AUDIO_BITRATE', None)
            audio_fps = getattr(self.config, 'OUTPUT_AUDIO_SAMPLE_RATE', 44100)
            pixel_format = getattr(self.config, 'OUTPUT_PIXEL_FORMAT', None)
            threads = getattr(self.config, 'OUTPUT_THREADS', None)

            ffmpeg_params = []
            crf = getattr(self.config, 'OUTPUT_CRF', None)
            if crf is not None and str(codec).lower() in {'libx264', 'libx265'}:
                ffmpeg_params += ['-crf', str(crf)]
            # Web playback friendliness.
            ffmpeg_params += ['-movflags', '+faststart']

            # Try different write methods for MoviePy 1.x vs 2.x compatibility
            try:
                clip.write_videofile(
                    str(output_path),
                    codec=codec,
                    preset=preset,
                    audio_codec=audio_codec,
                    audio_bitrate=audio_bitrate,
                    audio_fps=audio_fps,
                    temp_audiofile=None,
                    remove_temp=True,
                    threads=threads,
                    ffmpeg_params=ffmpeg_params or None,
                    pixel_format=pixel_format,
                    logger=None
                )
            except TypeError:
                # MoviePy 2.x may not accept logger parameter
                clip.write_videofile(
                    str(output_path),
                    codec=codec,
                    preset=preset,
                    audio_codec=audio_codec,
                    audio_bitrate=audio_bitrate,
                    audio_fps=audio_fps,
                    temp_audiofile=None,
                    remove_temp=True,
                    threads=threads,
                    ffmpeg_params=ffmpeg_params or None,
                    pixel_format=pixel_format,
                )

            logger.debug(f"Video written to {output_path}")

        except Exception as e:
            logger.error(f"Failed to write video to {output_path}: {e}")
            raise

    def cleanup(self):
        """Close video clip and free resources"""
        if self.video_clip:
            try:
                self.video_clip.close()
                logger.debug("Video clip closed")
            except Exception as e:
                logger.warning(f"Error closing video clip: {e}")

    def __enter__(self):
        """Context manager entry"""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.cleanup()
