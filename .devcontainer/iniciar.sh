#!/usr/bin/env bash
# Levanta el clúster al iniciar el Codespace.
set -e
for i in $(seq 1 60); do
  docker info >/dev/null 2>&1 && break
  sleep 1
done
docker compose up --build -d
sleep 5
python cliente/kvcli.py estado || true
