#!/usr/bin/env bash
# Kills one worker in the local cluster with SIGKILL, so it cannot clean up.
# Usage: kill-worker.sh POD_NAME
set -euo pipefail
node=jobrunner-control-plane
id=$(docker exec "$node" crictl ps -q --name '^worker$' --label "io.kubernetes.pod.name=$1")
[ -n "$id" ] || { echo "no running worker container in pod $1" >&2; exit 1; }
pid=$(docker exec "$node" crictl inspect -o go-template --template '{{.info.pid}}' "$id")
docker exec "$node" kill -9 "$pid"
