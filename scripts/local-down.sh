#!/usr/bin/env bash
# Deletes the local cluster and all jobs in it.
set -euo pipefail
kind delete cluster --name jobrunner
