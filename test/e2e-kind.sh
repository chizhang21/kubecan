#!/usr/bin/env bash
# Run against a Helm installation on a disposable Kind cluster.
set -euo pipefail
context=${1:?usage: bash test/e2e-kind.sh KIND_CONTEXT [RELEASE_NAMESPACE]}
operator_ns=${2:-kubecan-system}
k=(kubectl --context "$context")
ns=$("${k[@]}" create -f - -o jsonpath='{.metadata.name}' <<'YAML'
apiVersion: v1
kind: Namespace
metadata:
  generateName: kubecan-e2e-
  labels:
    pod-security.kubernetes.io/enforce: restricted
YAML
)
trap '"${k[@]}" delete "namespace/$ns" "runtimeclass/$ns" "storageclass/$ns" --ignore-not-found --wait=false' EXIT

# Give this run its own StorageClass UID and discovery history.
"${k[@]}" get storageclass standard -o json | python3 -c '
import json, sys
sc = json.load(sys.stdin)
sc["metadata"] = {"name": sys.argv[1]}
json.dump(sc, sys.stdout)
' "$ns" | "${k[@]}" create -f -
"${k[@]}" create -f - <<YAML
apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata:
  name: $ns
handler: runc
YAML
"${k[@]}" wait --for=create capabilitydiscovery/cluster --timeout=90s
"${k[@]}" wait capabilitydiscovery/cluster --for=condition=RuntimeDiscovered --timeout=90s
"${k[@]}" wait capabilitydiscovery/cluster --for=condition=StorageDiscovered --timeout=90s
"${k[@]}" wait capabilitydiscovery/cluster --for="jsonpath={.status.facts.runtimeClasses[?(@.name==\"$ns\")].handler}=runc" --timeout=90s
"${k[@]}" wait capabilitydiscovery/cluster --for='jsonpath={.status.facts.storageClasses[?(@.name=="standard")].name}=standard' --timeout=90s

"${k[@]}" wait capabilitydiscovery/cluster --for=condition=EvidenceDiscovered --timeout=90s
"${k[@]}" -n "$operator_ns" rollout status daemonset/kubecan-node --timeout=90s
echo "Checking $context in namespace $ns (operator namespace: $operator_ns)"
kn=("${k[@]}" -n "$ns")
"${kn[@]}" create rolebinding kubecan-probes --clusterrole=kubecan-probes --serviceaccount="$operator_ns:kubecan"
"${kn[@]}" create -f - <<YAML
apiVersion: kubecan.io/v1alpha1
kind: CapabilityCheck
metadata:
  name: runtime
spec:
  type: Runtime
  runtimeClassName: $ns
---
apiVersion: kubecan.io/v1alpha1
kind: CapabilityCheck
metadata:
  name: workspace
spec:
  type: Storage
  runtimeClassName: $ns
  storageClassName: $ns
---
apiVersion: kubecan.io/v1alpha1
kind: CapabilityCheck
metadata:
  name: semantics
spec:
  type: Storage
  storageClassName: $ns
  storageTest: FileSemantics
---
apiVersion: kubecan.io/v1alpha1
kind: CapabilityCheck
metadata:
  name: missing
spec:
  type: Runtime
  runtimeClassName: ${ns}-absent
YAML
# Assert the API server enforces the check contract, independently of reconciliation.
if error=$("${kn[@]}" create --dry-run=server -f - 2>&1 <<'YAML'
apiVersion: kubecan.io/v1alpha1
kind: CapabilityCheck
metadata:
  name: invalid-runtime
spec:
  type: Runtime
  storageClassName: standard
YAML
); then
  echo "API accepted a Runtime check without a runtimeClassName" >&2
  exit 1
fi
[[ "$error" == *"Runtime requires only runtimeClassName"* ]] || { echo "$error" >&2; exit 1; }
if error=$("${kn[@]}" patch capabilitycheck/runtime --dry-run=server --type=merge -p '{"spec":{"runtimeClassName":"changed"}}' 2>&1); then
  echo "API accepted a change to the check inputs" >&2
  exit 1
fi
[[ "$error" == *"create a new check to change the inputs"* ]] || { echo "$error" >&2; exit 1; }
if ! "${kn[@]}" wait capabilitycheck/runtime capabilitycheck/workspace capabilitycheck/semantics --for='jsonpath={.status.phase}=Succeeded' --timeout=150s; then
  "${kn[@]}" get capabilitychecks -o yaml
  "${kn[@]}" get events --sort-by=.metadata.creationTimestamp
  exit 1
fi
"${kn[@]}" wait capabilitycheck/missing --for='jsonpath={.status.reason}=NotFound' --timeout=30s
workspace=$("${kn[@]}" get capabilitycheck/workspace -o json)
probe_image=$(python3 -c 'import json, sys; print(json.loads(sys.argv[1])["status"]["probeImage"])' "$workspace")
"${kn[@]}" create -f - <<YAML
apiVersion: kubecan.io/v1alpha1
kind: CapabilityCheck
metadata:
  name: missing-marker
spec:
  type: Storage
  storageTest: Application
  storageClassName: $ns
  application:
    image: "$probe_image"
    command: ["/kubecan", "probe", "read", "missing-e2e-marker"]
YAML
"${kn[@]}" wait capabilitycheck/missing-marker --for='jsonpath={.status.completedAt}' --timeout=150s
"${kn[@]}" get capabilitycheck/missing-marker -o json | python3 -c '
import json, sys
s = json.load(sys.stdin)["status"]
assert (s["phase"], s["stage"]) == ("Failed", "RunApplication"), s
assert "read marker" in s["message"] and "kubecan-missing-e2e-marker" in s["message"] and "no such file" in s["message"], s
'
"${kn[@]}" get capabilitychecks
decoder=$(dirname "$0")/../examples/discovery.jq
for _ in {1..45}; do
  report=$("${k[@]}" get capabilitydiscoveries -o json | jq -c -f "$decoder")
  if jq -e --arg sc "$ns" '[.capabilities[] | select(.resource == $sc) | .lastSuccess] | (index($sc + "/workspace") != null and index($sc + "/semantics") != null)' <<< "$report" > /dev/null; then break; fi
  sleep 2
done
live_nodes=$("${k[@]}" get nodes -o json | jq -c '[.items[] | {key: .metadata.name, value: .metadata.uid}] | from_entries')
python3 -c '
import json, sys
s = json.load(sys.stdin)
sc, workspace, live_nodes = sys.argv[1], json.loads(sys.argv[2]), json.loads(sys.argv[3])
nodes = s["nodes"]
assert {n["name"]: n["uid"] for n in nodes} == live_nodes, nodes
assert all(n["agentStatus"] == "Fresh" for n in nodes), nodes
caps = {c["name"]: c for c in s["capabilities"] if c.get("resource") == sc}
assert caps["StorageDriver"]["provider"] == "Rancher", caps
assert caps["FileSemantics"]["lastSuccess"] == sc + "/semantics", caps
st = workspace["status"]
assert st["claimUID"] and st["writerNode"] and st["readerNode"], st
for role in ["write", "read"]:
    p = st["probeNodes"][role]
    assert p["uid"] == live_nodes[p["name"]] and p["podUID"], p
cap = caps["Persistence"]
actual = {n["name"] for n in nodes if {"resource": sc, "name": "Persistence"} in n.get("verified", [])}
assert cap["lastSuccess"] == sc + "/workspace" and actual == {st["writerNode"], st["readerNode"]} and cap["verifiedCount"] == len(actual), cap
' "$ns" "$workspace" "$live_nodes" <<< "$report"
# The operator should remove its temporary PVC and Pods while the result CRs still exist.
for _ in {1..45}; do
  remaining=$("${kn[@]}" get pods,pvc -o name)
  if [[ -z "$remaining" ]]; then exit 0; fi
  sleep 2
done
"${kn[@]}" get pods,pvc
exit 1
