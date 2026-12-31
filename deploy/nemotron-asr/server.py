"""
GX10 Multitalker Meeting Transcriber.

Same API and output as the server embedded in the original compose file
(POST /transcribe with multipart field "file" returns SegLST JSON), plus:

- GET /health for liveness checks (compose healthcheck, pipeline pre-check)
- /transcribe is a sync endpoint, so FastAPI runs it in a worker thread and
  the server keeps answering /health while a file is transcribed
- the uploaded filename is reduced to its basename (no path traversal)
- undecodable audio returns 422 instead of an unhandled 500
- a per-job timeout, and only the tail of NeMo's output in error responses
- every NeMo streaming setting the original passed is configurable by env,
  defaulting to the original values; DIAR_RIGHT_CONTEXT adds diarization
  lookahead, which costs nothing in latency terms for recorded files

Models are still loaded by a NeMo CLI subprocess per request (the original
behaviour): roughly 45 s fixed overhead per file.
"""

import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, File, HTTPException, UploadFile

NEMO_DIR = os.getenv("NEMO_DIR", "/opt/Speech")
SCRIPT = (
    f"{NEMO_DIR}/examples/asr/asr_cache_aware_streaming/"
    "speech_to_text_multitalker_streaming_infer.py"
)
ASR_MODEL = os.getenv("ASR_MODEL", "nvidia/multitalker-parakeet-streaming-0.6b-v1")
DIAR_MODEL = os.getenv("DIAR_MODEL", "nvidia/Nemotron-3-Diarization")
MAX_SPKS = os.getenv("MAX_SPEAKERS", "8")
ATT_CTX = os.getenv("ATT_CONTEXT_SIZE", "[70,13]")
MASKED_ASR = os.getenv("MASKED_ASR", "false")
FIFO_LEN = os.getenv("FIFO_LEN", "264")
SPKCACHE_UPDATE_PERIOD = os.getenv("SPKCACHE_UPDATE_PERIOD", "222")
DIAR_RIGHT_CONTEXT = os.getenv("DIAR_RIGHT_CONTEXT", "0")
JOB_TIMEOUT = int(os.getenv("ASR_JOB_TIMEOUT_SECONDS", "7200"))
ENABLE_INBOX = os.getenv("ENABLE_INBOX_WATCHER", "true").lower() == "true"

INBOX = Path(os.getenv("INBOX_DIR", "/data/inbox"))
OUTBOX = Path(os.getenv("OUTBOX_DIR", "/data/outbox"))
SUPPORTED = {".wav", ".mp3", ".m4a", ".flac", ".ogg", ".opus", ".mp4", ".mkv"}

gpu_lock = threading.Lock()


class AudioDecodeError(Exception):
    pass


def _tail(text, lines=40):
    return "\n".join((text or "").splitlines()[-lines:])


def run_pipeline(input_file: Path, output_json: Path) -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        wav_16k = Path(tmpdir) / "normalized_16k_mono.wav"
        decoded = subprocess.run(
            ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y", "-i", str(input_file),
             "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", str(wav_16k)],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
        )
        if decoded.returncode != 0:
            raise AudioDecodeError(_tail(decoded.stderr, 10))

        cmd = [
            "python", SCRIPT,
            f"asr_model={ASR_MODEL}",
            f"diar_model={DIAR_MODEL}",
            f"audio_file={wav_16k}",
            f"output_path={output_json}",
            f"max_num_of_spks={MAX_SPKS}",
            "single_speaker_mode=false",
            f"masked_asr={MASKED_ASR}",
            "parallel_speaker_strategy=true",
            "cache_gating=true",
            "binary_diar_preds=true",
            f"att_context_size={ATT_CTX}",
            f"fifo_len={FIFO_LEN}",
            f"spkcache_update_period={SPKCACHE_UPDATE_PERIOD}",
            f"diar_right_context={DIAR_RIGHT_CONTEXT}",
            "generate_realtime_scripts=false",
        ]
        with gpu_lock:
            try:
                res = subprocess.run(cmd, capture_output=True, text=True, timeout=JOB_TIMEOUT)
            except subprocess.TimeoutExpired:
                raise RuntimeError(f"NeMo inference exceeded {JOB_TIMEOUT}s")
        if res.returncode != 0:
            print("STDOUT:", res.stdout)
            print("STDERR:", res.stderr)
            raise RuntimeError(f"NeMo CLI failure:\n{_tail(res.stderr)}")


def watch_inbox() -> None:
    INBOX.mkdir(parents=True, exist_ok=True)
    OUTBOX.mkdir(parents=True, exist_ok=True)
    while True:
        for item in INBOX.iterdir():
            if not (item.is_file() and item.suffix.lower() in SUPPORTED
                    and not item.name.startswith(".")):
                continue
            out_file = OUTBOX / f"{item.stem}_transcript.json"
            proc_file = item.with_suffix(item.suffix + ".processing")
            try:
                item.rename(proc_file)
                run_pipeline(proc_file, out_file)
                proc_file.rename(OUTBOX / item.name)
            except Exception as e:
                (OUTBOX / f"{item.stem}_error.log").write_text(str(e))
                if proc_file.exists():
                    proc_file.rename(OUTBOX / f"{item.name}.failed")
        time.sleep(3)


@asynccontextmanager
async def lifespan(_app):
    if ENABLE_INBOX:
        threading.Thread(target=watch_inbox, daemon=True).start()
    yield


app = FastAPI(title="GX10 Multitalker Meeting Transcriber", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok", "busy": gpu_lock.locked()}


@app.post("/transcribe")
def transcribe_endpoint(file: UploadFile = File(...)):
    # Sync endpoint: FastAPI runs it in a worker thread, keeping /health live.
    name = Path(file.filename or "").name or "upload"
    with tempfile.TemporaryDirectory() as tmpdir:
        raw_path = Path(tmpdir) / name
        out_path = Path(tmpdir) / "speaker_attributed_output.json"
        with raw_path.open("wb") as f:
            shutil.copyfileobj(file.file, f)
        try:
            run_pipeline(raw_path, out_path)
        except AudioDecodeError as e:
            raise HTTPException(status_code=422, detail=f"Could not decode audio: {e}")
        except RuntimeError as e:
            raise HTTPException(status_code=500, detail=str(e))
        return json.loads(out_path.read_text())
