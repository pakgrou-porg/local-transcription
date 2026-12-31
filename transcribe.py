import os
import re
import logging
import requests
from pathlib import Path


logger = logging.getLogger(__name__)

DEFAULT_ENDPOINT_PATH = "/transcribe"
DEFAULT_HEALTH_PATH = "/openapi.json"
DEFAULT_TIMEOUT_SECONDS = 3600
CONNECT_TIMEOUT_SECONDS = 10

# A rendered SegLST turn: "[MM:SS] speaker_0: text" or "[H:MM:SS] Name: text"
DIARIZED_LINE_RE = re.compile(r"^\[\d+(?::\d{2}){1,2}\] [^:\n]+: ")


class TranscriptionError(Exception):
    """Raised when transcription service fails."""
    pass


def verify_transcript(transcript):
    """
    Verify that a transcript is valid and not placeholder/corrupt data.

    Verification rules:
    - Length must be > 50 characters (stripped)
    - Must not start with "{" (JSON)
    - Must not contain "action items:" (marker of auto-generated summary)
    - Must not contain "discussion topics:" (marker of auto-generated summary)
    - Must not start with "meeting subject:" (marker of auto-generated summary)

    The summary-marker rules only apply to unlabelled text. A diarized
    transcript (first line "[MM:SS] speaker: ...") cannot be a summary that was
    saved by mistake, and people legitimately say "action items:" in meetings.

    Args:
        transcript (str): Text to verify

    Returns:
        bool: True if transcript passes all checks, False otherwise
    """
    if not isinstance(transcript, str):
        return False

    stripped = transcript.strip()

    # Check minimum length
    if len(stripped) <= 50:
        logger.warning(f"Transcript too short (len={len(stripped)}): {stripped[:50]}")
        return False

    # Check for JSON marker
    if stripped.startswith("{"):
        logger.warning(f"Transcript appears to be JSON (invalid): {stripped[:100]}")
        return False

    if DIARIZED_LINE_RE.match(stripped):
        return True

    # Check for summary markers
    lower = stripped.lower()

    if "action items:" in lower:
        logger.warning(f"Transcript contains 'action items:' marker: {stripped[:100]}")
        return False

    if "discussion topics:" in lower:
        logger.warning(f"Transcript contains 'discussion topics:' marker: {stripped[:100]}")
        return False

    if lower.startswith("meeting subject:"):
        logger.warning(f"Transcript starts with 'meeting subject:' marker: {stripped[:100]}")
        return False

    return True


def _content_type_for_path(audio_file_path):
    """Return a reasonable multipart content type for the audio file."""
    suffix = Path(audio_file_path).suffix.lower()
    return {
        ".mp3": "audio/mpeg",
        ".wav": "audio/wav",
        ".flac": "audio/flac",
        ".m4a": "audio/mp4",
        ".ogg": "audio/ogg",
        ".opus": "audio/ogg",
    }.get(suffix, "application/octet-stream")


def _service_url(path):
    base_url = os.getenv("TRANSCRIBE_BASE_URL")
    if not base_url:
        raise TranscriptionError("TRANSCRIBE_BASE_URL not set in .env")
    return base_url.rstrip("/") + "/" + path.lstrip("/")


def is_service_available():
    """
    Return True if the transcription service answers its health endpoint.

    GETs TRANSCRIBE_BASE_URL plus TRANSCRIBE_HEALTH_PATH (default
    /openapi.json: the ASR server has no dedicated health route, but as a
    FastAPI app it always serves its schema). Used before downloading audio so
    an offline service does not turn queued recordings into 'error' records.
    """
    url = _service_url(os.getenv("TRANSCRIBE_HEALTH_PATH", DEFAULT_HEALTH_PATH))
    try:
        response = requests.get(url, timeout=CONNECT_TIMEOUT_SECONDS)
        response.raise_for_status()
    except requests.RequestException as e:
        logger.warning(f"Transcription service unavailable ({url}): {e}")
        return False
    return True


def validate_seglst(payload):
    """
    Validate a SegLST payload and return a cleaned list of segments.

    SegLST is a list of dicts with keys: speaker (str), start_time (number),
    end_time (number), words (str), and optionally session_id (str).

    Segments may overlap in time (normal for multitalker output), so only
    start_time <= end_time is enforced. Segments with empty text are dropped.
    The result is sorted by (start_time, end_time).

    Args:
        payload: Parsed JSON from the transcription service

    Returns:
        list[dict]: Cleaned segments, or None if the payload is not valid SegLST
    """
    if not isinstance(payload, list):
        logger.error(f"SegLST payload must be a list, got {type(payload).__name__}")
        return None

    segments = []
    for index, seg in enumerate(payload):
        if not isinstance(seg, dict):
            logger.error(f"SegLST segment {index} is not an object")
            return None

        speaker = seg.get("speaker")
        words = seg.get("words")
        start = seg.get("start_time")
        end = seg.get("end_time")

        if not isinstance(speaker, str) or not speaker:
            logger.error(f"SegLST segment {index} has invalid speaker: {speaker!r}")
            return None
        if not isinstance(words, str):
            logger.error(f"SegLST segment {index} has non-string words")
            return None
        if (
            isinstance(start, bool) or isinstance(end, bool)
            or not isinstance(start, (int, float)) or not isinstance(end, (int, float))
        ):
            logger.error(f"SegLST segment {index} has non-numeric times: {start!r}, {end!r}")
            return None
        if start < 0 or start > end:
            logger.error(f"SegLST segment {index} has invalid times: start={start}, end={end}")
            return None

        if not words.strip():
            continue

        cleaned = dict(seg)
        cleaned["words"] = words.strip()
        segments.append(cleaned)

    if not segments:
        logger.error("SegLST payload contained no segments with text")
        return None

    segments.sort(key=lambda s: (s["start_time"], s["end_time"]))
    return segments


def _format_timestamp(seconds, with_hours):
    total = int(seconds)
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if with_hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"


def render_seglst(segments):
    """
    Render SegLST segments as speaker-labelled text.

    Consecutive segments from the same speaker are merged under the timestamp
    of the first one:

        [00:01] speaker_0: This meeting is to plan ...
        [00:06] speaker_1: Sounds good.

    Args:
        segments (list[dict]): Validated segments, sorted by start_time

    Returns:
        str: Rendered transcript (empty string for no segments)
    """
    if not segments:
        return ""

    with_hours = max(s["end_time"] for s in segments) >= 3600

    turns = []
    for seg in segments:
        if turns and turns[-1]["speaker"] == seg["speaker"]:
            turns[-1]["words"].append(seg["words"])
        else:
            turns.append(
                {"speaker": seg["speaker"], "start": seg["start_time"], "words": [seg["words"]]}
            )

    return "\n".join(
        f"[{_format_timestamp(t['start'], with_hours)}] {t['speaker']}: {' '.join(t['words'])}"
        for t in turns
    )


def transcribe_audio_seglst(audio_file_path, session_id=None):
    """
    Send one audio file to the transcription service and return SegLST segments.

    POSTs multipart/form-data (field "file") to TRANSCRIBE_BASE_URL plus
    TRANSCRIBE_ENDPOINT_PATH (default /transcribe). The service handles files of
    any size and normalizes audio itself (ffmpeg to 16 kHz mono PCM), so the
    original recording is uploaded without chunking or re-encoding.

    Args:
        audio_file_path (str or Path): Path to the original audio file
        session_id (str, optional): Overrides the service-supplied session_id
            on every segment (the service reports its own internal file name)

    Returns:
        list[dict]: Validated SegLST segments, or None on failure

    Raises:
        TranscriptionError: If service configuration is invalid
    """
    audio_file_path = Path(audio_file_path)

    endpoint = _service_url(os.getenv("TRANSCRIBE_ENDPOINT_PATH", DEFAULT_ENDPOINT_PATH))
    timeout = int(os.getenv("TRANSCRIBE_TIMEOUT_SECONDS", str(DEFAULT_TIMEOUT_SECONDS)))

    if not audio_file_path.exists():
        logger.error(f"Audio file not found: {audio_file_path}")
        return None

    try:
        with open(audio_file_path, "rb") as f:
            files = {
                "file": (audio_file_path.name, f, _content_type_for_path(audio_file_path)),
            }
            logger.info(f"Sending transcription request to {endpoint} for {audio_file_path.name}")
            response = requests.post(
                endpoint,
                files=files,
                timeout=(CONNECT_TIMEOUT_SECONDS, timeout),
            )
        response.raise_for_status()

    except requests.Timeout:
        logger.error(f"Transcription request timed out (>{timeout}s) for {audio_file_path.name}")
        return None

    except requests.RequestException as e:
        logger.error(f"Transcription service error: {e}")
        return None

    try:
        payload = response.json()
    except ValueError as e:
        logger.error(f"Failed to parse transcription response: {e}")
        return None

    segments = validate_seglst(payload)
    if segments is None:
        return None

    if session_id:
        for seg in segments:
            seg["session_id"] = session_id

    speakers = {s["speaker"] for s in segments}
    logger.info(
        f"Transcription successful: {len(segments)} segments, {len(speakers)} speakers, "
        f"{segments[-1]['end_time']:.0f}s"
    )
    return segments


def transcribe_file_seglst(audio_file_path, session_id=None):
    """
    Transcribe an audio file and verify the result.

    Returns:
        tuple[list[dict], str]: (SegLST segments, rendered speaker-labelled text),
        or None if transcription or verification failed
    """
    segments = transcribe_audio_seglst(audio_file_path, session_id=session_id)
    if segments is None:
        return None

    text = render_seglst(segments)
    if not verify_transcript(text):
        logger.warning(f"Transcript verification failed for {audio_file_path}")
        return None

    return segments, text


def transcribe_file(audio_file_path):
    """
    Transcribe an audio file and return the rendered, verified transcript text.

    Convenience wrapper around transcribe_file_seglst for callers that do not
    need the structured segments.

    Returns:
        str: Speaker-labelled transcript text, or None on failure
    """
    result = transcribe_file_seglst(audio_file_path)
    return result[1] if result else None
