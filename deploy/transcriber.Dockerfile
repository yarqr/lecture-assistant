
FROM python:3.11-slim AS base

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

COPY --from=ghcr.io/astral-sh/uv:0.8.5 /uv /bin/
COPY pyproject.toml uv.lock ./

RUN uv sync --locked --no-dev --no-install-project --group transcriber

FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH=/app/src \
    FFMPEG_PATH=/usr/local/bin/ffmpeg

COPY --from=mwader/static-ffmpeg:9.1 /ffmpeg /ffprobe /usr/local/bin/
COPY --from=base /app/.venv .venv/
COPY src ./src

ENTRYPOINT ["python", "-m", "lecture_assistant.services.transcriber"]
