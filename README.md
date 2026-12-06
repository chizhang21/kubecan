# kubecan

Can this cluster run it?

kubecan is a Go operator that discovers Kubernetes and OpenShift cluster capabilities and checks them in the namespace where a workload will run.

## Supported domains

| Domain | What kubecan can tell you |
| --- | --- |
| Runtime | Which nodes report a RuntimeClass handler, and whether a Pod can run your command under that RuntimeClass. |
| Storage | Which driver and backend a StorageClass declares, whether a workspace survives Pod replacement, and whether a workload can read and write an S3-compatible bucket. |
| Network | Whether a Pod can resolve and reach an HTTP endpoint, and whether an ingress NetworkPolicy blocks one client while allowing another. |

## Usage

### Install with Helm

Install the [kubecan chart](charts/kubecan) once per cluster. It requires Kubernetes 1.30 or later. The controller, Linux node agent, and built-in probes share one image.

On a local Kind cluster named `dev`, build and load the chart's default image, then install:

```sh
docker build -t kubecan:dev .
kind load docker-image kubecan:dev --name dev
helm upgrade --install kubecan ./charts/kubecan \
  --kube-context kind-dev --namespace kubecan-system --create-namespace --wait
```

For a published version, use the OCI Helm install command on its [GitHub Release](https://github.com/chizhang21/kubecan/releases). The packaged chart pins the controller, node agent, and probes to the tested linux/amd64 image digest.

Alternatively, build and publish the image to a registry your cluster can pull from. Set `image.repository` and a version-specific `image.tag`, or set `image.digest` to pin the image. For example, after publishing `registry.example.com/kubecan:v0.1.0`:

```sh
helm upgrade --install kubecan ./charts/kubecan \
  --kube-context my-cluster --namespace kubecan-system --create-namespace --wait \
  --set image.repository=registry.example.com/kubecan --set-string image.tag=v0.1.0
```

The node agent requires bound Pod service account tokens and read-only `hostPath` mounts. Set `nodeAgent.enabled=false` to install without host-level evidence if those mounts are not permitted. Other discovery and explicit checks still work.

**Upgrades and removal.** Helm installs the bundled CRDs on first install but does not upgrade or delete them. If a new chart changes the CRD schemas, update the CRDs from that chart before upgrading. Finish running checks, including object marker cleanup, before uninstalling the release. Uninstalling does not delete the check history or discovery data.

To adopt an existing manifest-based installation, install the chart in the same namespace with `--take-ownership` (Helm 3.17+) and set the image to the one you intend to run. Do not delete the CRDs: deleting them also deletes the existing custom resources.

### Which tool should I use?

Suppose a controller wants to start a Pod with RuntimeClass `kata` and mount the existing PVC `workspace` in `my-workload`.

1. **What is configured?** Read `kubectl get capabilitydiscovery cluster -o yaml` for the summary; [join the pages](#reading-a-discovery-result) for the full inventory. Finding `kata` or a StorageClass is not proof that this Pod can run.
2. **Is there a known problem with my proposed Pod?** Import [`github.com/chizhang21/kubecan/pkg/preflight`](pkg/preflight) into your controller. No kubecan installation is required. With your manager's uncached reader and proposed Pod, call:

   ```go
   problems, readErr := preflight.Validate(ctx, mgr.GetAPIReader(), "my-workload", pod.Spec)
   ```

   Each problem has a `Field`, `Reason`, and `Message`. For example, mounting a block PVC through `volumeMounts` yields `VolumeModeMismatch` at `spec.containers[0].volumeMounts[0].name`. A non-nil `readErr` means the result is incomplete; retry or report it separately from confirmed problems. The caller needs only `get` on the selected RuntimeClass (cluster scope) and referenced PVCs (workload namespace). A Pending PVC is not necessarily unusable. An empty result with no error is not a scheduling or admission decision.
3. **Does a replacement Pod actually read the data?** Run the existing [persistence check](examples/storage.yaml). Set its StorageClass to the one backing `workspace` and its optional `runtimeClassName` to `kata`. It tests a temporary claim, **not** the existing `workspace` PVC. Use the cluster context you passed to Helm and grant the probe role once in the workload namespace. If the Helm release is not in `kubecan-system`, substitute its namespace in `--serviceaccount`.

```sh
kubectl -n my-workload create rolebinding kubecan-probes \
  --clusterrole=kubecan-probes --serviceaccount=kubecan-system:kubecan
kubectl -n my-workload apply -f examples/storage.yaml
kubectl -n my-workload wait capabilitycheck/workspace-readback \
  --for='jsonpath={.status.completedAt}' --timeout=6m
kubectl -n my-workload get capabilitycheck workspace-readback -o yaml
```

A `Succeeded` result means the second Pod mounted the same PVC and read the first Pod's marker. The result identifies where each Pod ran. If the check fails, its stage and reason identify where it stopped. Other examples cover [running a workload image](examples/runtime-workload.yaml), [restoring a snapshot](examples/storage-snapshot.yaml), [accessing an S3 bucket](examples/object-storage.yaml) and [testing network isolation](examples/check-network-isolation.yaml).

## Custom resources

Both CRDs use the API group and version `kubecan.io/v1alpha1`.

| Resource | Scope | When to use it |
| --- | --- | --- |
| [`CapabilityDiscovery/cluster`](#capabilitydiscovery) | Cluster | Read the controller's inventory to see what is configured, which nodes report it and where a check has succeeded. |
| [`CapabilityCheck`](#capabilitycheck) | Namespace | Submit one check for a workload and read its result, including the stage, reason and execution details. |

### CapabilityDiscovery

The controller creates `CapabilityDiscovery/cluster` and refreshes it on class, node and check changes and every 30 seconds. Discovery reads existing objects and node observations. Probe Pods, claims and snapshots are created only for an explicit `CapabilityCheck`.

**Runtime and node coverage.** For each RuntimeClass, kubecan matches its node selector against node labels and its handler name against the inventory published by each kubelet. For example, a node can match a Kata class's selector before any Pod has run there. A successful Runtime check adds that node to verified coverage for the class. Handler matching works with any RuntimeClass.

On Linux nodes the agent checks the identity of `/dev/kvm` against the kernel's KVM registration. For nodes selected by a class with a `kata` or `kata-*` handler, or labeled `kubecan.io/probe-kvm=true`, it also reads the Intel or AMD nested virtualization setting. These observations expire after three minutes. Verifying VM isolation for a running sandbox requires evidence from that runtime.

#### Storage drivers and backend types

Discovery reads each StorageClass, the installed CSIDrivers and current-node CSI registrations. `StorageDriver` identifies the driver provider and product from the provisioner ID. `StorageProtocol` gives the declared backend `storageType` (Block, File or Object), the protocol when known, and its source. The facts retain the provisioner and the specific parameters used. Class names, access modes and filesystem formats do not establish a backend or appliance vendor.

| Backend | Examples | Evidence |
| --- | --- | --- |
| Block | AWS EBS (including EKS Auto Mode), Azure Disk, Google Persistent Disk, Alibaba Cloud Disk, Ceph RBD, Longhorn | Dedicated provisioner. A block backend can present ext4 or XFS to a Pod. |
| File | AWS EFS, Google Filestore, Alibaba Cloud NAS, Dell PowerScale, CephFS, upstream NFS and SMB | Dedicated provisioner. A generic NFS driver identifies NFS, while the server manufacturer remains unknown. |
| Object | AWS Mountpoint and Yandex CSI S3, Google Cloud Storage FUSE, Alibaba Cloud OSS | Driver identity distinguishes S3, GCS and OSS even when the Pod sees a filesystem. |
| Selected by class parameters | Synology, Azure Files, NetApp Trident | Synology selects iSCSI or NVMe (Block), NFS or SMB (File), with iSCSI as its default. Azure Files uses its protocol settings and SMB default. A recognized Trident `backendType` distinguishes SAN from NAS; the transport may still be unknown. |
| Driver identity only | VMware vSphere CSI, Dell PowerStore and PowerMax, Rancher Local Path, Kubernetes CSI Hostpath | The provisioner identifies the driver. kubecan leaves the backend type unknown. |

Unlisted drivers and classes with insufficient backend evidence report `Unknown` for that classification. The inventory also includes installed CSI drivers used without a StorageClass, with their known backend type and node registration count. [Driver catalog](internal/controller/catalog.go) · [Synology protocols](https://github.com/SynologyOpenSource/synology-csi#creating-storage-classes) · [Azure Files parameters](https://github.com/kubernetes-sigs/azurefile-csi-driver/blob/master/docs/driver-parameters.md) · [Trident backend types](https://docs.netapp.com/us-en/trident-2602/trident-use/trident-fsx-storageclass-pvc.html) · [S3 CSI example](https://github.com/yandex-cloud/k8s-csi-s3/blob/master/deploy/kubernetes/examples/storageclass.yaml)

#### Cloud storage cost hints

Before submitting a check, look at the selected StorageClass's `StorageDriver` entry. Discovery marks recognized AWS, Azure, Google Cloud and Alibaba Cloud drivers with `cloudProvider`. Drivers that can use a generic S3-compatible endpoint need backend evidence to identify the cloud provider.

```sh
kubectl get capabilitydiscoveries -o json | jq -f examples/discovery.jq |
  jq '.capabilities[] | select(.name == "StorageDriver" and .costHint != null) |
    {class: .resource, cloudProvider, costHint}'
```

The first rate covers baseline Amazon EBS gp3 capacity at **USD 0.08 per GiB-month** in `us-east-1`. A 1 GiB probe volume held for five minutes would cost about **USD 0.00000926** in capacity charges. The example uses a 30-day month. It excludes compute, snapshots, additional volumes, and other charges. Actual billing depends on when the cloud provider deletes the resource. An estimate requires an explicit gp3 class using `WaitForFirstConsumer` and a single region supported by its current eligible EC2 CSI registrations. With insufficient placement or pricing information, the hint reports `Unknown` and gives a reason. Each rate includes its source and verification date. [AWS regional rate](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-plan-storage-compare-volume-types.html) · [AWS billing method](https://aws.amazon.com/ebs/pricing/) · [Rate catalog](internal/controller/cloud_cost.go)

#### Reading a discovery result

Read a class declaration alongside its checks. For example, a StorageClass that allows expansion reports `Declared`. A successful expansion check adds evidence that the mounted filesystem grew and its data survived. The report links the most recent successful and unsuccessful checks for the current class UID. `Mixed` means it retains both kinds of outcome. A failed inventory read preserves the last published report.

A probe records the Pod UID and the bound Node's name and UID when its container starts. Current node coverage requires the same Node UID. Runtime coverage also requires the node to match the current RuntimeClass selector. CSI registration counts and node pages use CSINodes owned by the current Node UID. Old checks without this evidence remain available as history. Storage results can retain class-level evidence after a node is replaced. Runtime execution and node mounts require a matching current node to report `Verified`. File semantics is attributed to the writer, and snapshot, application and expansion to the reader or application Pod.

Read the summary with `kubectl get capabilitydiscovery cluster -o yaml`. To query full coverage, read the objects in one Kubernetes list. The controller writes all pages before switching the summary. Large class inventories also use pages. Repeated scans with identical results reuse the same pages.

```sh
kubectl get capabilitydiscoveries -o json | jq -f examples/discovery.jq |
  jq --arg sc standard '{
    facts: [.facts.storageClasses[] | select(.name == $sc)],
    capabilities: [.capabilities[] | select(.resource == $sc)],
    verifiedNodes: [.nodes[] | select(any(.verified[]?; .resource == $sc and .name == "Persistence")) | .name]
  }'
```

When upgrading from the earlier v1alpha1 layout, read class inventories from `status.facts` in place of `status.runtime` and `status.storage`. Use the joined report's `nodes` for node lists, and namespaced `CapabilityCheck` objects for the history previously in `status.facts.checks`.

### CapabilityCheck

A check runs once in the target namespace and has a five-minute deadline. Create a new check for each run. The probe container's exit determines completion even when an injected sidecar keeps running. The result applies to the tested workload and placement.

#### Runtime checks

Select a RuntimeClass to run the built-in non-root startup probe, or supply your workload's image, command and resource requests or limits. The command gets writable scratch space at `/tmp`. A successful run contributes to the class's verified node coverage. A workload command failure stays on that check. [Startup example](examples/runtime.yaml) · [Workload command example](examples/runtime-workload.yaml)

#### Storage checks

Select a StorageClass and a check from the table below. These probes exercise mounted filesystems, including classes whose driver is absent from the discovery catalog. Raw block I/O is outside their coverage. You can also select the workload's RuntimeClass, node and volume group. An explicitly requested group must match the one admitted on the Pod.

| `spec.storageTest` | What a successful check demonstrates |
| --- | --- |
| `Persistence` (default) | A writer stores the check UID in a 1 GiB RWO filesystem PVC. After that Pod is deleted, a replacement Pod mounts it and reads the exact UID. |
| `Migration` | After the writer is removed, a reader on a different node mounts the same RWO claim and reads the marker. |
| `SharedAccess` | Two Pods on distinct nodes hold the same RWX claim concurrently. Each probe returns the other Pod’s UID from the marker exchange. |
| `Expansion` | The controller records a target 1 GiB above the largest of the admitted request, bound PV capacity and PVC capacity. PV and PVC report at least that capacity, the mounted filesystem grows, and the marker survives. |
| `Snapshot` | A ready snapshot restores into a new PVC and the restored volume contains the marker. The restore requests the larger of 1 GiB and the snapshot's reported `status.restoreSize`. Set `snapshotClassName` to a class for the same driver. |
| `FileSemantics` | Independent processes contend for and release a POSIX record lock, offset writes read back correctly, symbolic links resolve, each successful same-directory rename publishes the replacement at its target, and concurrent reads see complete payloads. |
| `Application` | The supplied non-root `application.image` mounts a fresh PVC at `/workspace` and executes `application.command`. Its exit status determines the result. |

An Application check already in progress during upgrade reuses its claim after any older writer Pod is removed.

Migration and shared access require two ready Linux nodes that meet placement requirements. If fewer qualify, the result is `Inconclusive`. A requested node selects the writer. Shared access pins both participating Pod identities; replacing either participant makes the result inconclusive. Older shared-access results without matching Pod receipts and confirmed RWX mode retain mount evidence until a new run verifies the exchange.

Status records the stage, reason, actual nodes and volume identity. The controller cleans up temporary resources after completion or deletion. A `Retain` storage or snapshot class can retain the underlying volume or snapshot.

#### Object storage checks

An `ObjectStorage` check uses the workload's ServiceAccount to write a unique marker to an S3-compatible bucket, read it back and delete it. A pass includes the backend's delete acknowledgement. This check requires an endpoint that supports the S3 operations and a workload identity integration that exchanges a projected token for temporary STS credentials. [Object storage example](examples/object-storage.yaml)

<details>
<summary>Workload identity, permissions and recovery</summary>

Choose a bucket and region, with an optional prefix and HTTPS endpoint. The workload identity integration supplies `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE`. An installation using its own STS can inject `AWS_ENDPOINT_URL_STS`. Its CA must be trusted by the probe.

The probe conditionally creates a marker keyed by the Check UID, reads and compares its content, then deletes that version using the returned ETag as a precondition when available. The workload identity needs put, get and version-specific delete access to that prefix, and version-specific reads on versioned buckets. A PUT without a version ID is removed by naming its null version. A successful check includes the backend’s delete acknowledgement. On interruption a finalizer uses the same identity to remove the marker. A lost PUT acknowledgement makes the check inconclusive. Recovery requires listing versions with the exact marker key as the prefix and reading candidate versions. Recovery compares the marker content before deleting a matching version and skips existing delete markers. On unversioned buckets, a concurrent overwrite between the read and delete is protected only if the backend enforces conditional DELETE. Use a probe-only prefix on backends that ignore this condition. If cleanup is denied, the check retains the key and retries cleanup after permissions are restored. [S3 conditional deletes](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html)

The probe sends a bounded receipt containing a hash of the marker key. The controller verifies it and records the full key in `status.objectStorage.key`. If a backend returns an identity too large to fit, the probe omits the ETag and version ID together rather than truncating a delete target. If cleanup is still needed, it uses the exact-key version scan described above. Kubernetes also shares a 12 KiB termination-message budget across a Pod's containers; if injected sidecars leave too little room, an incomplete receipt is rejected rather than treated as success.

During an upgrade, the controller accepts earlier full-key receipts and uses the current probe image for new cleanup Pods; it does not rerun an old writer. This also covers bucket names admitted by earlier versions. An unreadable receipt alone never confirms deletion. Finish object checks before rolling back to a controller that cannot read the new receipts.

Finish object checks before deleting their namespace. Kubernetes stops admitting recovery Pods once namespace deletion starts. If a finalizer reports `NamespaceTerminating`, use bucket administration to check all versions of the exact key in `status.objectStorage.key`. Remove only the version whose payload matches `kubecan:<check UID>` followed by a newline. Once no such version remains, remove the `kubecan.io/object-marker` finalizer from that check.

</details>

#### Network checks

`Connectivity` checks an HTTP or HTTPS URL from a Pod with the selected workload labels, ServiceAccount, runtime and placement. The result shows DNS resolution, TCP connection and HTTP response separately. An IP literal skips DNS. HTTP success requires a 2xx response from the requested origin. A readiness gate keeps probe clients out of ordinary ready Service endpoints when labels match a Service selector. Services that publish unready addresses also include unready Pods. [Connectivity example](examples/network.yaml)

Set `network.test: Isolation` to check ingress policy enforcement. Two clients first read a unique marker from the same temporary Service. The controller then applies a policy that permits only one client. The permitted client continuously reads the marker throughout the restricted test. A pass requires three consecutive blocked connections spanning at least four seconds while the control remains reachable, followed by a final successful control read. A network outage or a gap of more than two seconds between control samples makes the result inconclusive. The restricted client allows 30 seconds for policy convergence. Results and resource identities appear under `status.isolation`. Existing policies in the namespace apply throughout the check. [Isolation example](examples/check-network-isolation.yaml)

## RBAC

The controller reads discovery sources cluster-wide, creates the summary and its pages, deletes superseded pages, and updates both CRD status subresources. Probe resource permissions come from a namespace RoleBinding to `kubecan-probes`. The Helm chart creates this binding in the release namespace. Use `kubecan-viewer` for discovery readers and a namespace binding to `kubecan-check-submitter` for trusted probe submitters. They can select an application image, a workload ServiceAccount and the endpoint that receives signed S3 requests.

The node agent's separate ServiceAccount can only create and patch ConfigMaps in the operator namespace. Admission restricts it to the report for its bound Pod. The controller can patch agent Pod annotations in the operator namespace. Its node agent container drops all capabilities and mounts host `/dev` and `/sys` read-only to inspect device and kernel metadata. Clusters enforcing restricted hostPath admission need an allowance for the node agent; on OpenShift this includes its SCC. Workload probes disable the default Kubernetes API token mount. Object storage probes use the workload identity integration’s projected token.

## Development

[GitHub Actions CI](.github/workflows/ci.yml) runs on pushes to `main` and on pull requests targeting `main` when they are opened, reopened, or updated with commits. A push to a feature branch does not trigger a separate push run. Merging a PR triggers a new run on the resulting `main` commit.

Both triggers use the same job: check Go formatting, run `go vet` and Helm lint, run the Go unit tests with the race detector, then build `kubecan:dev`. The image stays on the runner; CI does not publish or deploy it.

To build and test locally with Go 1.26 or later:

```sh
go build -o /tmp/kubecan ./cmd/kubecan
go vet ./...
go test -race ./...
helm lint --strict ./charts/kubecan
docker build -t kubecan:dev .
```

## License

kubecan is licensed under the [Apache License, Version 2.0](LICENSE). The release chart includes `LICENSE`, and the container image includes it at `/licenses/kubecan/LICENSE`.

## Releasing and maintaining kubecan

### Cutting a release

Push a new `vX.Y.Z` or `vX.Y.Z-rc.N` tag pointing to a commit already on `main`. For example, `git tag -a v0.1.0-rc.1 <commit> -m 'Release candidate'` followed by `git push origin v0.1.0-rc.1`. GitHub tag rulesets restrict creation of `v*` tags to repository admins and block updates and deletions.

The [release workflow](.github/workflows/release.yml) runs the shared CI checks, uses Buildx’s `docker-container` driver to export a single linux/amd64 image archive, verifies the packaged chart’s image references, and runs the Kind end-to-end suite with that image and chart. Only the subsequent publishing job has write permissions. It publishes the versioned image at `ghcr.io/chizhang21/kubecan`, the chart at `oci://ghcr.io/chizhang21/charts/kubecan` (version without `v`), and a GitHub Release with install instructions. RCs are marked as prereleases; no `latest` image or deployment is produced. After first publication, check that **both** GHCR packages are public before advertising anonymous installs.

If publication fails, use **Re-run failed jobs** within seven days to reuse the exact tested artifacts. Matching registry content is skipped; conflicting versions are never intentionally replaced. If the artifacts have expired and a rebuild differs, cut a new version rather than moving a tag or overwriting a package.

### Maintenance

Regenerate the checked-in API artifacts after changing the Go types:

```sh
go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.22.0 object crd paths=./api/... output:crd:artifacts:config=charts/kubecan/crds
```

On a disposable Linux Kind cluster with kubecan installed via Helm, the node agent enabled, and the standard StorageClass, run `bash test/e2e-kind.sh kind-dev`. Pass the release namespace as the second argument if it is not `kubecan-system`. The suite checks runtime execution, persistence, file semantics, discovery, and cleanup.
