#!/usr/bin/env bash
# SIS #4 local cluster. Apps run in kind; Kafka, ScyllaDB, Redis (state + cache), DynamoDB Local, Mailpit and
# Prometheus/Grafana keep running in docker compose and are reached from pods through host.docker.internal.
#   scripts/kind.sh up     create the cluster, install metrics-server + KEDA, build and load images, apply the overlay
#   scripts/kind.sh load   rebuild and reload images, then restart the deployments
#   scripts/kind.sh down   delete the cluster
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=${CLUSTER:-notif}
NS=notifications
METRICS_SERVER_VERSION=v0.7.2
KEDA_VERSION=2.16.1
SERVICES="api persister router scheduler status inapp campaign lagexporter worker mockprovider"

say() { echo "$(date +%T) == $*"; }

images() {
  for s in $SERVICES; do
    say "build notif-$s:dev"
    docker build -q --build-arg SERVICE="$s" -t "notif-$s:dev" . >/dev/null
  done
  for s in $SERVICES; do
    say "load notif-$s:dev into kind"
    kind load docker-image --name "$CLUSTER" "notif-$s:dev" >/dev/null
  done
}

addons() {
  say "metrics-server $METRICS_SERVER_VERSION (kubelet certs on kind are self-signed, hence --kubelet-insecure-tls)"
  kubectl apply -f "https://github.com/kubernetes-sigs/metrics-server/releases/download/$METRICS_SERVER_VERSION/components.yaml"
  kubectl -n kube-system patch deployment metrics-server --type=json \
    -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]' || true
  say "KEDA $KEDA_VERSION"
  kubectl apply --server-side -f "https://github.com/kedacore/keda/releases/download/v$KEDA_VERSION/keda-$KEDA_VERSION.yaml"
  kubectl -n keda rollout status deploy/keda-operator --timeout=180s
  kubectl -n keda rollout status deploy/keda-operator-metrics-apiserver --timeout=180s
  kubectl -n kube-system rollout status deploy/metrics-server --timeout=180s
}

dns_check() {
  say "checking that pods resolve host.docker.internal"
  if kubectl run dnscheck --rm -i --restart=Never --image=busybox:1.36 -- nslookup host.docker.internal >/dev/null 2>&1; then
    say "host.docker.internal resolves"
    return
  fi
  gw=$(docker network inspect kind -f '{{range .IPAM.Config}}{{.Gateway}} {{end}}' | awk '{for(i=1;i<=NF;i++) if ($i ~ /^[0-9]+\./) {print $i; exit}}')
  say "host.docker.internal does not resolve; mapping it to the kind gateway $gw in CoreDNS"
  kubectl -n kube-system get configmap coredns -o jsonpath='{.data.Corefile}' > /tmp/Corefile
  if ! grep -q host.docker.internal /tmp/Corefile; then
    awk -v gw="$gw" '/^\.:53 \{/ {print; print "    hosts {\n        " gw " host.docker.internal\n        fallthrough\n    }"; next} {print}' /tmp/Corefile > /tmp/Corefile.new
    kubectl -n kube-system create configmap coredns --from-file=Corefile=/tmp/Corefile.new --dry-run=client -o yaml | kubectl apply -f -
    kubectl -n kube-system rollout restart deploy/coredns
    kubectl -n kube-system rollout status deploy/coredns --timeout=120s
  fi
}

up() {
  command -v kind >/dev/null || { echo "kind missing: brew install kind" >&2; exit 1; }
  if ! kind get clusters | grep -qx "$CLUSTER"; then
    say "create kind cluster $CLUSTER"
    kind create cluster --name "$CLUSTER" --config deploy/k8s/kind-config.yaml
  fi
  kubectl config use-context "kind-$CLUSTER" >/dev/null
  addons
  images
  kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
  dns_check
  say "apply deploy/k8s/overlays/local"
  kubectl apply -k deploy/k8s/overlays/local
  kubectl -n "$NS" rollout status deploy/api --timeout=240s || true
  kubectl -n "$NS" get pods,hpa,scaledobjects
}

load() {
  images
  kubectl -n "$NS" rollout restart deploy
  kubectl -n "$NS" rollout status deploy/api --timeout=240s
}

case "${1:-up}" in
  up) up ;;
  load) load ;;
  down) kind delete cluster --name "$CLUSTER" ;;
  *) echo "usage: $0 up|load|down" >&2; exit 2 ;;
esac
