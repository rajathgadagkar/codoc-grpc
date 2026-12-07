#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
python3 -m grpc_tools.protoc \
    -I"$ROOT/proto" \
    --python_out="$ROOT" \
    --grpc_python_out="$ROOT" \
    "$ROOT/proto/document.proto"
echo "Generated document_pb2.py and document_pb2_grpc.py"
