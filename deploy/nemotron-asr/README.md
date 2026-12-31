# Nemotron multitalker ASR stack (draft)

A revised version of the Portainer stack that serves `POST /transcribe` on
`asus:8080`. The API and the SegLST output are unchanged, so the pipeline
works with either version. Nothing here has been deployed or built yet.

## What changed and why

| Original stack | Draft |
| --- | --- |
| Every container start runs `apt-get`, installs uv, and reinstalls NeMo with `pip install -e`. The API is down for minutes after each restart. | All of that happens once, at `docker build` time (`Dockerfile`). |
| NeMo is cloned from `main` the first time `/workspace/Speech` doesn't exist. The version you run depends on when that first clone happened. | Pinned by `NEMO_REF`. |
| No health endpoint. | `GET /health` plus a compose `healthcheck`. The pipeline can use it with `TRANSCRIBE_HEALTH_PATH=/health`. |
| `async def /transcribe` runs blocking subprocesses on the event loop, so the server can't respond to anything during a job. | Sync endpoint. FastAPI runs it in a thread pool. |
| The uploaded filename is used as a path. | Reduced to its basename. |
| ffmpeg failures are unhandled 500 errors. Error responses include NeMo's full stdout. | 422 for audio it can't decode. Only the last part of stderr is returned. |
| No job timeout. | `ASR_JOB_TIMEOUT_SECONDS` (default 7200). |
| `fifo_len`/`spkcache_update_period` are hard-coded. Diarization lookahead isn't exposed. | All configurable by env, with defaults identical to the original. `DIAR_RIGHT_CONTEXT` is new. |

Not changed: the models still load in a NeMo CLI subprocess for every
request. A 5-second clip took 49 s end to end on 2026-12-31, almost all of it
model loading. Keeping the models loaded in-process would remove that cost,
but it means rewriting the NeMo example script into the server. That needs
testing on the GX10 and is left as a follow-up.

## Rollout

1. Find the NeMo commit that works today:
   `git -C /opt/nemotron-asr/workspace/Speech rev-parse HEAD`
2. Build on the GPU host from this directory:
   `docker build -t local/nemotron-asr:latest --build-arg NEMO_REF=<commit> .`
3. Optional side-by-side test: run with `API_PORT=8081`, then transcribe a
   known meeting on both ports and compare the speaker assignments.
4. In Portainer, replace the stack with `docker-compose.yml`, or with its
   `image:` reference only, since the image is already built. Set `NEMO_REF`
   in the stack env.
5. In the pipeline `.env`, set `TRANSCRIBE_HEALTH_PATH=/health`.

## Tuning diarization

`DIAR_RIGHT_CONTEXT` gives the diarizer extra lookahead frames. Live streaming
can't afford that delay, but finished recordings can. Run one multi-speaker
recording at `0` and at a few larger values, and keep the setting that
mislabels fewest speaker turns. The cost is GPU memory and time on long files.
`ATT_CONTEXT_SIZE=[70,13]` is already the most accurate ASR setting the model
card lists.
