# Baked image for the GX10 multitalker meeting transcriber.
#
# Everything the old compose command installed on every container start
# (apt packages, uv, NeMo, FastAPI) is installed once at build time, and NeMo
# is pinned to a commit so an upstream change on main cannot break the server.
#
# Build on the GPU host:
#   docker build -t local/nemotron-asr:latest \
#     --build-arg NEMO_REF=<commit> deploy/nemotron-asr
#
# To keep exactly the NeMo version that works today, use the commit of the
# existing checkout:  git -C /opt/nemotron-asr/workspace/Speech rev-parse HEAD
FROM nvcr.io/nvidia/pytorch:26.02-py3

# NeMo Speech main as of 2026-12-30. Override with the commit you have tested.
ARG NEMO_REF=000d4a357e7200bee4c514c45a39f7159458bf60

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg libsndfile1 git curl \
    && rm -rf /var/lib/apt/lists/*

RUN curl -LsSf https://astral.sh/uv/install.sh | sh
ENV PATH="/root/.local/bin:${PATH}"

RUN git clone https://github.com/NVIDIA-NeMo/Speech.git /opt/Speech \
    && git -C /opt/Speech checkout "${NEMO_REF}"

RUN uv pip install --system --break-system-packages fastapi uvicorn python-multipart \
    && cd /opt/Speech \
    && uv pip install --system --break-system-packages -e ".[asr]" --no-build-isolation

COPY server.py /app/server.py

WORKDIR /app
EXPOSE 8080
CMD ["python", "-m", "uvicorn", "server:app", "--app-dir", "/app", "--host", "0.0.0.0", "--port", "8080"]
