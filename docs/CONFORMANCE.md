# Kubernetes v1.37.2 Conformance

Rusternetes is a from-scratch Rust reimplementation of Kubernetes. This document tracks conformance testing results against the official Kubernetes **v1.37.2** e2e conformance suite.

## Current Status: 462 / 462 (100.0%)

**462 of 462 official `[Conformance]` specs pass (100.0%)** with `0` failed and `0` pending (`2,744` non-conformance specs skipped out of `3,206` total) using the unmodified `registry.k8s.io/conformance:v1.37.2` image and official CNCF **Hydrophone v0.8.0** (`sigs.k8s.io/hydrophone`, single-pass `-p 1` mode, `e2e.log` + `junit_01.xml`) in `1h 38m 24s` (`5904.0s`) on a 2-node CRI-O + etcd cluster (control-plane + worker node and keyless `--worker-only` worker node with mTLS worker CRI, native Kubernetes v1.37 Protobuf wire decoding, and `TokenRequest`-minted ServiceAccount tokens with automatic kubelet rotation).

| Run Mode | Runner | Specs | Passed | Failed | Pending | Time |
|---|---|---:|---:|---:|---:|---:|
| Official single-pass (`-p 1`) | CNCF Hydrophone v0.8.0 | 462 | 462 | 0 | 0 | 5904.0s (1h 38m 24s) |
| Split parallel (`--procs=4`) + `[Serial]` (`--procs=1`) | Ginkgo | 462 | 462 | 0 | 0 | 2345.7s (39m 06s) |

### Results by SIG

All 10 Kubernetes Special Interest Groups pass at 100.0% (a spec carrying multiple SIG tags counts once in each tagged SIG):

| SIG | Passed | Failed | Skipped | Pass Rate |
|---|---:|---:|---:|---:|
| `sig-api-machinery` | 100 / 100 | 0 | 0 | 100.0% |
| `sig-apps` | 60 / 60 | 0 | 0 | 100.0% |
| `sig-architecture` | 1 / 1 | 0 | 0 | 100.0% |
| `sig-auth` | 27 / 27 | 0 | 0 | 100.0% |
| `sig-cli` | 17 / 17 | 0 | 0 | 100.0% |
| `sig-instrumentation` | 4 / 4 | 0 | 0 | 100.0% |
| `sig-network` | 47 / 47 | 0 | 0 | 100.0% |
| `sig-node` | 104 / 104 | 0 | 0 | 100.0% |
| `sig-scheduling` | 11 / 11 | 0 | 0 | 100.0% |
| `sig-storage` | 91 / 91 | 0 | 0 | 100.0% |

## Conformance Progression

| Stage | Suite | Pass | Fail | Total | Pass Rate | Notes |
|---|---|---:|---:|---:|---:|---|
| v1.35 R103 | v1.35.0 | 245 | 196 | 441 | 55.6% | Initial baseline |
| v1.35 R127 | v1.35.0 | 397 | 44 | 441 | 90.0% | Core CRUD, watch, and controller fixes |
| v1.35 R147 | v1.35.0 | 398 | 43 | 441 | 90.2% | 31 fixes deployed |
| v1.35 R155 | v1.35.0 | 403 | 38 | 441 | 91.4% | Webhook and storage fixes |
| v1.35 R160 | v1.35.0 | 415 | 26 | 441 | 94.1% | Final v1.35 run |
| v1.37 R1 | v1.37.2 | 418 | 44 | 462 | 90.5% | Initial Kubernetes v1.37.2 target upgrade |
| v1.37 R2 | v1.37.2 | 458 | 4 | 462 | 99.1% | Single-node CRI-O, projected credentials, OpenAPI/CRD/aggregator parity |
| v1.37 R3 | v1.37.2 | 458 | 4 | 462 | 99.1% | OIDC/JWKS + rustls front-proxy hardening |
| v1.37 R4 | v1.37.2 | 462 | 0 | 462 | 100.0% | 2-node CRI-O + etcd, mTLS worker CRI, `TokenRequest` SA tokens |
| **v1.37 Hydrophone** | **v1.37.2** | **462** | **0** | **462** | **100.0%** | **Official CNCF Hydrophone v0.8.0 single-pass `-p 1` run (`e2e.log` + `junit_01.xml`), Protobuf v1.37 schemas, CRD conversion/selectable-field watches, projected SA token rotation** |

## Remaining Failures

None (`0` failed, `0` skipped across all `462` official `[Conformance]` specs).

## API Resources Implemented

Rusternetes implements 60+ resource types across 14 API groups. All resources support full CRUD operations, watch, list with field/label selectors, and status subresources where applicable.

### Core (api/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| Namespaces | Implemented | Isolation, finalizers, cascading delete |
| Pods | Implemented | Full lifecycle, init containers, probes, exec/attach/port-forward |
| Services | Implemented | ClusterIP, NodePort, LoadBalancer |
| Endpoints | Implemented | Auto-managed by endpoints controller |
| ConfigMaps | Implemented | |
| Secrets | Implemented | |
| Nodes | Implemented | Registration, status reporting, conditions |
| ServiceAccounts | Implemented | Token generation, automount |
| Events | Implemented | |
| PersistentVolumes | Implemented | Binding, reclaim policies |
| PersistentVolumeClaims | Implemented | Dynamic provisioning |
| ResourceQuotas | Implemented | |
| LimitRanges | Implemented | Default injection, constraint validation |
| ReplicationControllers | Implemented | |
| PodTemplates | Implemented | |
| ComponentStatus | Implemented | |
| Bindings | Implemented | Used by scheduler |

### Apps (apps/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| Deployments | Implemented | Rolling updates, rollbacks, scale subresource |
| ReplicaSets | Implemented | Scale subresource, owner references |
| StatefulSets | Implemented | Ordered pod management, scale subresource, rolling updates |
| DaemonSets | Implemented | Node-targeted scheduling |
| ControllerRevisions | Implemented | History tracking for StatefulSets and DaemonSets |

### Batch (batch/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| Jobs | Implemented | Completions, parallelism, backoff limits, indexed mode, FailIndex |
| CronJobs | Implemented | Schedule-based job creation |

### Networking (networking.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| Ingress | Implemented | HTTP/HTTPS routing |
| IngressClass | Implemented | |
| NetworkPolicies | Implemented | Ingress/egress rules, pod/namespace selectors |

### Networking (networking.k8s.io/v1alpha1)

| Resource | Status | Notes |
|----------|--------|-------|
| IPAddresses | Implemented | |
| ServiceCIDRs | Implemented | |

### RBAC (rbac.authorization.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| Roles | Implemented | |
| RoleBindings | Implemented | |
| ClusterRoles | Implemented | Aggregation rules |
| ClusterRoleBindings | Implemented | |

### Storage (storage.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| StorageClasses | Implemented | |
| CSIDrivers | Implemented | |
| CSINodes | Implemented | |
| CSIStorageCapacity | Implemented | |
| VolumeAttachments | Implemented | |

### Scheduling (scheduling.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| PriorityClasses | Implemented | Preemption support |

### Coordination (coordination.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| Leases | Implemented | Leader election, node heartbeats |

### API Extensions (apiextensions.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| CustomResourceDefinitions | Implemented | Validation, status/scale subresources, categories |
| Custom Resource Instances | Implemented | Full CRUD for any registered CRD |

### Admission Registration (admissionregistration.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| ValidatingWebhookConfigurations | Implemented | |
| MutatingWebhookConfigurations | Implemented | |
| ValidatingAdmissionPolicies | Implemented | CEL expression evaluation |
| MutatingAdmissionPolicies | Implemented | CEL mutation & bindings (v1 / v1beta1) |

### Flow Control (flowcontrol.apiserver.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| PriorityLevelConfigurations | Implemented | |
| FlowSchemas | Implemented | |

### Certificates (certificates.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| CertificateSigningRequests | Implemented | Approval subresource |
| ClusterTrustBundles | Implemented | Projected volume trust bundles (v1 / v1beta1) |
| PodCertificateRequests | Implemented | Projected workload credentials (v1 / v1beta1) |

### Storage Migration (storagemigration.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| StorageVersionMigrations | Implemented | Live storage version rewrite controller |

### Policy (policy/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| PodDisruptionBudgets | Implemented | |

### Autoscaling (autoscaling/v2)

| Resource | Status | Notes |
|----------|--------|-------|
| HorizontalPodAutoscalers | Implemented | |

### Resource (resource.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| ResourceClaims | Implemented | v1, v1beta2, v1beta1 |
| ResourceClaimTemplates | Implemented | v1, v1beta2, v1beta1 |
| ResourceSlices | Implemented | v1, v1beta2, v1beta1 |
| DeviceClasses | Implemented | v1, v1beta2, v1beta1 |
| DeviceTaintRules | Implemented | Scheduler taint filtering |

### Snapshot Storage (snapshot.storage.k8s.io/v1)

| Resource | Status | Notes |
|----------|--------|-------|
| VolumeSnapshots | Implemented | |
| VolumeSnapshotClasses | Implemented | |
| VolumeSnapshotContents | Implemented | |

## Key Conformance Features

Beyond basic CRUD, these API-level features are implemented:

- **Server-Side Apply** — Field managers, conflict detection, field ownership tracking
- **Watch API** — Streaming watches with bookmarks, keep-alive, resource version semantics, WatchCache multiplexer
- **Patch formats** — Strategic Merge Patch, JSON Patch (RFC 6902), JSON Merge Patch (RFC 7386)
- **Subresources** — Status and scale subresources for all applicable resource types
- **API discovery** — Aggregated discovery, per-group resource listings, OpenAPI v2 and v3
- **Table format** — Responses formatted for kubectl's tabular output
- **Admission control** — Mutating and validating webhooks, ValidatingAdmissionPolicy with CEL
- **CRD features** — Schema validation, status subresource, scale subresource, categories
- **Pod operations** — Exec, attach, and port-forward via WebSocket
- **Dry-run** — Server-side dry-run for create, update, and patch
- **Selectors** — Field selectors and label selectors on list and watch
- **Pagination** — Limit/continue token support for large collections
- **Garbage collection** — Cascade delete via owner references, foreground and background modes
- **Finalizers** — Pre-deletion hooks with finalizer semantics
- **Authentication** — TLS/mTLS, token-based auth, service account tokens
- **Authorization** — Full RBAC evaluation
- **Pod security** — PodSecurity admission (enforce level from namespace labels)
- **In-place resize** — KEP-1287 pod resource resize without restart
- **RuntimeClass** — Overhead injection via podFixed

## Controllers

The controller manager runs 31 controllers:

- Deployment, ReplicaSet, StatefulSet, DaemonSet
- Job, CronJob
- Endpoints, EndpointSlice
- PV/PVC binding, dynamic volume provisioner
- Volume snapshot, volume expansion
- Garbage collector, TTL controller
- HPA, VPA, PDB
- Namespace lifecycle, taint eviction
- Service account token controller
- Service (ClusterIP/NodePort allocation), LoadBalancer
- Node lifecycle
- NetworkPolicy, Ingress
- CRD, CSR
- ResourceClaim

## Performance Optimizations

The following optimizations have been applied to improve throughput and reduce latency:

- **Lock-free etcd access** — etcd client uses gRPC/HTTP2 multiplexing (no mutex)
- **Watch-driven kubelet** — Reacts to pod changes via etcd watch instead of pure polling
- **Reduced etcd round-trips** — Create/update use transactions with inline GET for mod_revision
- **Single-pass selector filtering** — Field and label selectors applied in one JSON serialization pass
- **Bounded watch channels** — Prevents unbounded memory growth with slow clients
- **Release binary optimization** — LTO, single codegen unit, symbol stripping

See `docs/PERFORMANCE_PLAN.md` for the full optimization roadmap.

## Running Conformance Tests

### Option 1: Official CNCF Hydrophone Runner (Recommended)

```bash
go install sigs.k8s.io/hydrophone@v0.8.0

hydrophone \
  --kubeconfig ~/.kube/rusternetes-config \
  --conformance \
  --conformance-image registry.k8s.io/conformance:v1.37.2 \
  -p 1 \
  --output-dir ./conformance-results
```

Hydrophone launches the unmodified `registry.k8s.io/conformance:v1.37.2` pod inside the cluster and downloads the official CNCF submission artifacts (`e2e.log` and `junit_01.xml`) to `./conformance-results`.

### Option 2: Helper Script (Hydrophone or Sonobuoy)

```bash
# Build and start the cluster
export KUBELET_VOLUMES_PATH=$(pwd)/.rusternetes/volumes
podman compose build
podman compose up -d
bash scripts/bootstrap-cluster.sh

# Run the conformance suite
bash scripts/run-conformance.sh

# Monitor progress
bash scripts/conformance-progress.sh
```

KUBECONFIG: `~/.kube/rusternetes-config`

## References

- [Kubernetes Conformance Requirements](https://github.com/cncf/k8s-conformance)
- [Kubernetes API Conventions](https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md)
- [Kubernetes Conformance Testing](https://github.com/cncf/k8s-conformance/blob/master/instructions.md)
