# Development Tasks (`dev/tasks/`)

This directory contains automation and development task scripts.

> **Important**: `ap` automatically discovers executable scripts in `dev/tasks/` matching reserved prefixes:
> - `build-*`: Executed as build tasks during `ap build` and `ap deploy`.
> - `test-*`: Executed as test tasks during `ap test`.
> - `lint-*`: Executed as lint tasks during `ap lint`.
> - `test-e2e*`: Executed as end-to-end test tasks during `ap e2e`.
>
> New scripts added to `dev/tasks/` must pick prefixes deliberately. Standalone utility or maintenance scripts (such as `sandboxd-image` or `deploy-to-kube`) must use names outside these reserved prefixes so they are not run unexpectedly during every build or deploy cycle.

## Workload Identity Federation (`setup-workload-identity-federation`)

For Kubernetes clusters running outside GKE (such as kOps on GCE, AWS EKS, or on-premises clusters), pods cannot access the GKE metadata server. In order for the `eval-runner` controller and UI to authenticate to GCP and access the artifact storage bucket, cluster identity must be established with GCP Workload Identity Federation:
1. Run `./dev/tasks/setup-workload-identity-federation` first to configure the Workload Identity Pool and OIDC provider using uploaded cluster JWKS keys (no publicly reachable cluster OIDC endpoint required).
2. Run `./dev/tasks/setup-artifact-bucket` next to create the artifact storage bucket and grant IAM permissions to the controller and UI ServiceAccounts.
3. Set `gcpWorkloadIdentityProvider` in `eval-runner-config` with the provider resource name printed by `setup-workload-identity-federation`.

### Usage

```bash
./dev/tasks/setup-workload-identity-federation \
    --project <project-id> \
    --pool <workload-identity-pool-id> \
    [--provider <provider-id>] \
    [--kubeconfig <path>] \
    [--dry-run]
```

### Steps Performed

1. **Read Cluster OIDC Issuer and JWKS**: Retrieves the OIDC issuer from `kubectl get --raw /.well-known/openid-configuration` (validating it is an `https://` URL) and signing keys from `kubectl get --raw /openid/v1/jwks`.
2. **Workload Identity Pool**: Ensures the global workload identity pool exists in the target GCP project (`gcloud iam workload-identity-pools create`).
3. **OIDC Provider**: Creates or updates the OIDC provider (`create-oidc` / `update-oidc`) with the uploaded JWKS, attribute mapping (`google.subject`, `attribute.namespace`, `attribute.service_account_name`), and allowed audiences (the provider's default audience plus the fixed audience `eval-runner.gke-labs.dev/gcp-workload-identity`).
4. **Summary & Instructions**: Outputs the provider resource name to set as `gcpWorkloadIdentityProvider` in `eval-runner-config`.

### Federation Contract

The deployment manifest contract requires:
- The projected Kubernetes ServiceAccount token mounted at `/var/run/secrets/eval-runner/gcp/token` (audience: `eval-runner.gke-labs.dev/gcp-workload-identity`).
- The provider resource name set via `gcpWorkloadIdentityProvider` in `eval-runner-config`.
- Credentials are built in-process by the controller and UI using `golang.org/x/oauth2/google/externalaccount` without requiring a credential configuration file or `GOOGLE_APPLICATION_CREDENTIALS` environment variable.

### ServiceAccount Signing-Key Rotation

Because the cluster's JWKS is read from the cluster and uploaded directly to GCP (`--jwk-json-path`), the provider trusts the uploaded public keys. When the Kubernetes cluster rotates its ServiceAccount signing keys, **`setup-workload-identity-federation` must be re-run** to refresh the uploaded keys in the GCP OIDC provider.

## Artifact Storage Bucket Setup (`setup-artifact-bucket`)

`./dev/tasks/setup-artifact-bucket` creates the GCS artifact bucket (if absent, with uniform bucket-level access enabled) and grants direct principal IAM permissions to the `eval-runner` controller and UI Kubernetes ServiceAccounts in a given Workload Identity Pool.

On non-GKE clusters, run `setup-workload-identity-federation` first to establish the pool and OIDC provider, followed by `setup-artifact-bucket` to provision the bucket and bindings. On GKE clusters, `./dev/tasks/deploy-to-gke` invokes `setup-artifact-bucket` automatically using the cluster's GKE workload identity pool (`<project>.svc.id.goog`).

### Usage

```bash
./dev/tasks/setup-artifact-bucket \
    --project <project-id> \
    --bucket <bucket-name> \
    --location <bucket-location> \
    --workload-identity-pool <pool-id> \
    [--namespace <namespace>] \
    [--dry-run]
```

### Steps Performed

1. **Artifact Storage Bucket**: Ensures the bucket exists in `<location>` with uniform bucket-level access enabled (`gcloud storage buckets create`).
2. **Bucket IAM Bindings**: Grants direct principal bucket IAM permissions (no Google service accounts or impersonation):
   - `roles/storage.objectAdmin` to `system:serviceaccount:<namespace>:eval-runner-controller` (or `ns/<namespace>/sa/eval-runner-controller` for GKE pools)
   - `roles/storage.objectViewer` to `system:serviceaccount:<namespace>:eval-runner-ui` (or `ns/<namespace>/sa/eval-runner-ui` for GKE pools)

The principal subject format depends on the pool:
- GKE pools (`<project>.svc.id.goog`): `ns/<namespace>/sa/<name>`
- Other pools: `system:serviceaccount:<namespace>:<name>`

## Service Portal Eviction Protection (`configure-service-portals`)

`./dev/tasks/configure-service-portals` idempotently hardens existing shared caching service-portal Deployments (`registry-service-portal`, `ocicache-service-portal`, `goproxy-service-portal`, `httpcache-service-portal`) in `eval-runner-service-portals` (or `--namespace <ns>`) so DinD `kind-cluster` disk pressure cannot evict them:

- Ensures the `eval-runner-service-portal` `PriorityClass` exists and sets `priorityClassName: eval-runner-service-portal`.
- Sets pod annotation `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"`.
- Adds required `nodeAffinity` excluding `eval-runner.gke-labs.dev/kind=true`.
- Ensures every container sets explicit CPU and memory requests/limits (avoiding `BestEffort` QoS) without overwriting custom values.

`./dev/tasks/deploy-to-kube` runs this script automatically after deploying manifests when service portals are enabled.

```bash
./dev/tasks/configure-service-portals [--namespace eval-runner-service-portals] [--dry-run]
```

