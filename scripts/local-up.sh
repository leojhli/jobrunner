#!/usr/bin/env bash
# Builds jobrunner and runs all of it in a local kind cluster. Safe to run again.
set -euo pipefail
cd "$(dirname "$0")/.."

for tool in docker kind kubectl; do
  command -v "$tool" >/dev/null || { echo "Please install $tool first." >&2; exit 1; }
done
docker info >/dev/null 2>&1 || { echo "Docker is not running." >&2; exit 1; }
k() { kubectl --context kind-jobrunner "$@"; }

# Passwords are made once and kept in .local/, which git ignores.
mkdir -p .local && chmod 700 .local
random() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
[ -s .local/admin-token ] || random > .local/admin-token
[ -s .local/grafana-password ] || random > .local/grafana-password
[ -s .local/postgres-password ] || random > .local/postgres-password

docker build -t jobrunner:dev . &
build=$!
kind get clusters 2>/dev/null | grep -qx jobrunner ||
  kind create cluster --name jobrunner --config deploy/k8s/local/kind.yaml --wait 120s
wait "$build"
kind load docker-image jobrunner:dev --name jobrunner

k apply -f deploy/k8s/base/namespaces.yaml
secret() { k -n jobrunner create secret generic "$@" --dry-run=client -o yaml | k apply -f - ; }
cat > .local/jobrunner.env <<EOF
JR_DATABASE_URL=postgres://jobrunner:$(cat .local/postgres-password)@postgres:5432/jobrunner?sslmode=disable
JR_ADMIN_TOKEN=$(cat .local/admin-token)
EOF
secret jobrunner --from-env-file=.local/jobrunner.env
secret postgres --from-file=password=.local/postgres-password
secret grafana --from-file=password=.local/grafana-password
k apply -k deploy/k8s/local
# The image tag never changes, so ask for new pods explicitly.
k -n jobrunner rollout restart deployment/api deployment/worker
for d in statefulset/postgres deployment/api deployment/worker deployment/prometheus deployment/grafana; do
  k -n jobrunner rollout status "$d" --timeout=300s
done

cat <<'EOF'

jobrunner is up.
  API      http://localhost:8080
  Grafana  http://localhost:3000   user admin, password in .local/grafana-password

  export JOBCTL_TOKEN=$(cat .local/admin-token)
  go run ./cmd/jobctl submit --follow busybox:1.37 -- echo hello

Remove everything again with: scripts/local-down.sh
EOF
