#!/bin/bash
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Tries packaging/kubernetes/ironbus.yaml, and what docs/CLUSTER.md says about it ("In Kubernetes"): three brokers start, one
# of them loses its volume, and two more come.
#
# Usage: scripts/ci/kubernetes-smoke.sh <image>
#
# Needs Docker, kind and kubectl. The cluster that it makes is removed at the end.
set -euo pipefail

image="${1:?usage: kubernetes-smoke.sh <image>}"
example="$(dirname "$0")/../../packaging/kubernetes/ironbus.yaml"
name="ironbus-smoke"
password="smoke-$$"
work="$(mktemp -d)"
export KUBECONFIG="$work/kubeconfig"

clean_up() {
	code=$?
	if [ "$code" != 0 ]; then
		echo "::error::kubernetes-smoke: it stops after \"$step\""
		kubectl get pods,pvc -o wide || true
		kubectl get events --sort-by=.lastTimestamp | tail -30 || true
		kubectl logs -l app=ironbus --prefix --tail=30 --max-log-requests=5 || true
	fi
	kind delete cluster --name "$name" || true
	rm -r "$work"
	exit "$code"
}
step="nothing"
trap clean_up EXIT

begin() {
	step="$1"
	echo "=== $(date +%T) $step"
}

# Runs a command of the program in the pod $1. It gets the password on stdin.
with_password() {
	pod="$1"
	shift
	printf %s "$password" | kubectl exec -i "$pod" -- ironbus "$@" --addr ironbus:7777 --user app --password-file -
}

apply() {
	kubectl apply -f "$work/ironbus.yaml"
	wait_until_ready
}

wait_until_ready() {
	# The one that was there before can still be ready for a moment.
	sleep 5
	kubectl rollout status statefulset/ironbus --timeout=300s
	kubectl wait --for=condition=Ready pod -l app=ironbus --timeout=300s
	kubectl get pods -o wide
}

# Publishes message number $1, and reads all until then in the pod $2.
publish_and_read() {
	with_password ironbus-1 pub "message-$1"
	found="$(with_password "$2" sub --group "group-$1" --max 100 --ack)"
	count="$(grep -c "payload=message-" <<<"$found" || true)"
	if [ "$count" != "$1" ]; then
		echo "$found"
		echo "::error::$2 gets $count instead of $1 messages"
		exit 1
	fi
}

begin "a Kubernetes with three nodes"
cat >"$work/kind.yaml" <<-END
	kind: Cluster
	apiVersion: kind.x-k8s.io/v1alpha4
	nodes: [{ role: control-plane }, { role: worker }, { role: worker }, { role: worker }]
END
kind create cluster --name "$name" --config "$work/kind.yaml" --wait 180s
# Only an image with a tag of its own is not pulled.
docker tag "$image" ironbus:smoke
kind load docker-image ironbus:smoke --name "$name"

begin "the first start"
head -c 32 /dev/urandom >"$work/cluster.secret"
printf %s "$password" | docker run --rm -i --user "$(id -u):$(id -g)" -v "$work:/work" "$image" \
	passwd --auth-config /work/users.toml --user app --scopes publish,subscribe
kubectl create secret generic ironbus --from-file="$work/users.toml" --from-file="$work/cluster.secret"
sed 's|image: ghcr.io/.*|image: ironbus:smoke|' "$example" >"$work/ironbus.yaml"
apply
publish_and_read 1 ironbus-3

begin "a lost volume"
kubectl delete pvc data-ironbus-2 --wait=false
kubectl delete pod ironbus-2
wait_until_ready
publish_and_read 2 ironbus-2

begin "two more brokers"
last='3=ironbus-3.ironbus.$(NAMESPACE):7400'
more="$last,4=ironbus-4.ironbus.\$(NAMESPACE):7400,5=ironbus-5.ironbus.\$(NAMESPACE):7400"
grep -qF "$last" "$work/ironbus.yaml"
sed -i "s|$last|$more|" "$work/ironbus.yaml"
apply
sed -i 's|replicas: 3|replicas: 5|' "$work/ironbus.yaml"
apply
publish_and_read 3 ironbus-5
[ "$(kubectl get pods -l app=ironbus -o name | wc -l)" = 5 ]
