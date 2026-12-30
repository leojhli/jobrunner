#!/usr/bin/env bash
# Deploys jobrunner to AWS. This costs money until you run scripts/aws-down.sh:
# see docs/aws.md. Terraform shows its plan and asks before creating anything.
set -euo pipefail
cd "$(dirname "$0")/.."
for tool in terraform aws docker kubectl git; do
  command -v "$tool" >/dev/null || { echo "Please install $tool first." >&2; exit 1; }
done
tf() { terraform -chdir=deploy/terraform "$@"; }

tf init
tf apply

mkdir -p .local && chmod 700 .local
export KUBECONFIG="$PWD/.local/aws-kubeconfig"
region=$(tf output -raw region)
aws eks update-kubeconfig --region "$region" --name "$(tf output -raw cluster_name)"

repo=$(tf output -raw repository_url)
image="$repo:$(date -u +%Y%m%d%H%M%S)"
aws ecr get-login-password --region "$region" | docker login --username AWS --password-stdin "${repo%%/*}"
docker build --platform linux/amd64 -t "$image" .
docker push "$image"

random() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
[ -s .local/aws-admin-token ] || random > .local/aws-admin-token
[ -s .local/aws-grafana-password ] || random > .local/aws-grafana-password
cat > .local/aws.env <<EOF
JR_DATABASE_URL=$(tf output -raw database_url)
JR_ADMIN_TOKEN=$(cat .local/aws-admin-token)
EOF
kubectl apply -f deploy/k8s/base/namespaces.yaml
kubectl -n jobrunner create secret generic jobrunner --from-env-file=.local/aws.env --dry-run=client -o yaml | kubectl apply -f -
kubectl -n jobrunner create secret generic grafana --from-file=password=.local/aws-grafana-password --dry-run=client -o yaml | kubectl apply -f -
kubectl kustomize deploy/k8s/aws | sed "s#image: jobrunner\$#image: $image#" | kubectl apply -f -
for d in api worker prometheus grafana; do
  kubectl -n jobrunner rollout status "deployment/$d" --timeout=300s
done

cat <<'EOF'

jobrunner is running on AWS. Nothing is open to the internet; reach it with:
  export KUBECONFIG=.local/aws-kubeconfig
  kubectl -n jobrunner port-forward service/api 8080:80
  kubectl -n jobrunner port-forward service/grafana 3000:3000

When you are done, stop the costs with: scripts/aws-down.sh
EOF
