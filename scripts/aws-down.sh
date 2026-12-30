#!/usr/bin/env bash
# Deletes everything aws-up.sh created, including the database and its jobs.
set -euo pipefail
cd "$(dirname "$0")/.."
terraform -chdir=deploy/terraform destroy
