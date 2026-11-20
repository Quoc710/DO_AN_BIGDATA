#!/usr/bin/env bash
# Bat cong cu do (Mac/Linux). Chi can Docker.
set -e
cd "$(dirname "$0")"
mkdir -p ket-qua-cong-cu
docker info >/dev/null 2>&1 || { echo "Docker chua chay."; exit 1; }
echo "Dang bat cac container (lan dau mat 10-20 phut)..."
docker compose --profile streaming --profile app --profile bench up -d --build
until curl -fs http://localhost:8090/api/defaults >/dev/null; do sleep 3; done
echo "San sang: http://localhost:8090"
(command -v xdg-open >/dev/null && xdg-open http://localhost:8090) || (command -v open >/dev/null && open http://localhost:8090) || true
