#!/usr/bin/env bash
# Start the benchmark tool (Mac/Linux), Docker only. / Bat cong cu do, chi can Docker.
set -e
cd "$(dirname "$0")"
mkdir -p ket-qua-cong-cu
docker info >/dev/null 2>&1 || { echo "Docker is not running. / Docker chua chay."; exit 1; }
echo "Starting the containers, the first time takes 10 to 20 minutes... / Dang bat cac container, lan dau mat 10-20 phut..."
docker compose --profile streaming --profile app --profile bench up -d --build
until curl -fs http://localhost:8090/api/defaults >/dev/null; do sleep 3; done
echo "Ready / San sang: http://localhost:8090"
(command -v xdg-open >/dev/null && xdg-open http://localhost:8090) || (command -v open >/dev/null && open http://localhost:8090) || true
