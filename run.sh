#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

export MT_PIPELINE_CONFIG="${MT_PIPELINE_CONFIG:-$SCRIPT_DIR/config.yaml}"
HOST="${MT_PIPELINE_HOST:-127.0.0.1}"
PORT="${MT_PIPELINE_PORT:-18900}"

if ss -tln 2>/dev/null | grep -q ":${PORT} "; then
  echo "警告：端口 ${PORT} 已被占用，请先停止旧的 mt-pipeline 进程再启动（避免继续访问旧版本代码）。" >&2
  exit 1
fi

echo "启动 mt-pipeline 研发流水台: http://${HOST}:${PORT}"
uv sync --frozen -q
exec "$SCRIPT_DIR/.venv/bin/uvicorn" mt_pipeline.app:app --host "$HOST" --port "$PORT"
