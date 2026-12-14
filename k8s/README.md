# Kosha k8s manifests

Kustomize layout for running `kosha-server` in its own **`kosha`**
namespace. Manifests stay product-generic: no customer account names,
bucket names, or IAM role ARNs are committed here.

For segment bucket versioning, PostgreSQL PITR and the quarterly namespace
recovery drill, see [Backups and namespace point-in-time recovery](../docs/operations/backup-restore.md).

    k8s/
      base/     Namespace, ServiceAccount, ConfigMap, three Deployments
                (kosha = ingest, kosha-query = query, kosha-indexer =
                compaction), two Services
                (kosha-service, kosha-ingest-service), an HPA for the query
                tier — env-agnostic defaults only (includes kosha NVMe
                node-pool scheduling for the ingest Deployment; see below)
      components/internal-tls/
                opt-in: TLS between pods + HTTPS probes (see "Encryption in
                transit"); not included by stage or prod
      stage/    floating `:main` image tag + larger memory for warm hydration
      prod/     versioned release image tag
      saas/     multi-tenant SaaS cell: base + internal-tls + tenant quotas,
                fair admission, /v1 only, SSE-KMS, S3 WAL, metering,
                billing, console, usage reconcile (see "Multi-tenant SaaS
                cells" and ../docs/deployment-model.md)
      ingest-worker/
                sandboxed ingest worker pod (#629): parses untrusted uploads
                from S3 with no catalog credentials, CPU/memory limits and
                per-file timeouts; writes to Kosha with the tenant's key

## Query/ingest split and request routing

Kosha runs as three Deployments sharing one binary, differentiated by
`KOSHA_ROLE` (set explicitly per-Deployment, overriding the shared
ConfigMap). The role is validated at startup (#254): `query` requires
`KOSHA_INGEST_HOST`, `ingest`/`indexer` must not set it, `indexer` requires
`DATABASE_URL`, and a contradiction exits the pod with a clear message. See
`docs/configuration.md#roles`.

- **`kosha`** (`role: ingest`) — the single, pinned write target. Exactly
  one replica, on the dedicated NVMe pool (see below), `Recreate` strategy.
  Since #254 it holds a per-namespace writer lease in Postgres
  (`kosha.writer_leases`) and every manifest CAS checks the lease's fencing
  token, so a second writer started by mistake is refused (503) instead of
  silently rebasing onto the first. Keep `replicas: 1` + `Recreate` anyway:
  the lease makes a second writer safe, not useful, and binaries from before
  #254 do not check fencing (roll every writer to a fencing build before
  relying on it). A restarted pod that did not release its lease waits up to
  `KOSHA_WRITER_LEASE_TTL_MS` (30 s) before it accepts writes for a
  namespace the old pod held. It sets `KOSHA_COMPACTION_ON_INGEST=false`.
- **`kosha-indexer`** (`role: indexer`) — horizontally-scaled compaction
  and WAL-to-segment indexing (`deployment-indexer.yaml`, `hpa-indexer.yaml`,
  #254). Uses `RollingUpdate` and scales independently via HPA. Runs the
  compaction scheduler with per-namespace compaction leases in
  `kosha.writer_leases` so peer indexers shard namespaces without racing
  each other's merges, publishing by manifest CAS + rebase. With
  `KOSHA_WAL_INDEXING=indexer` (and `KOSHA_WAL_MODE=s3`), indexer pods also
  consume durable WAL ranges under per-namespace writer leases and fenced
  manifest CAS; killing an indexer mid-build loses no acknowledged writes.
  Serves only probes, `POST /v1/admin/compact*` and
  `GET /v1/admin/compaction-*` (everything else is 404); no Service routes
  to it. Stage/prod overlays for its resources are left to ops.
- **`kosha-query`** (`role: query`) — stateless, horizontally-scaled reads.
  No hostPath, no NVMe pinning, an `emptyDir` cache that cold-starts from
  the Postgres manifest + S3 segments (bounded, ~15-20s for a full
  namespace). Scaled by `hpa-query.yaml` on CPU utilization — requires the
  cluster's metrics-server to actually be healthy (`kubectl top pods -n
  kosha` returning real numbers, not `FailedGetResourceMetric`) or the HPA
  is a no-op.

  The deployment and HPA start at three replicas. Zone spread requires
  eligible worker capacity across three AZs to place one replica in each;
  hostname anti-affinity prefers distinct nodes. The PDB keeps two query
  replicas available during voluntary evictions. See the
  [HA deployment and failover runbook](../docs/high-availability.md)
  before rolling this out or changing the ingest replica count.

**Clients only ever need `kosha-service`** — for both reads and writes,
exactly like a single OpenSearch cluster endpoint. `kosha-service` selects
`role: query`; a query pod handles most reads itself and *transparently forwards*
writes and reads of writer-local state to `kosha-ingest-service` (which selects
`role: ingest`), relaying the response back verbatim. This includes existence
checks so they see acknowledged writes that have not been flushed.
`kosha-ingest-service` is not meant for direct
client use; it exists as the forwarding target and an optional bypass for
admin/migration scripts.

One extra internal network hop per write (client → query pod → ingest pod
→ back) is the accepted tradeoff for zero client-side routing logic and no
cross-repo config change. Writes aren't the CPU bottleneck here — search
scoring is — so this is cheap.

## Namespace pinning (dedicated query pool)

`PATCH` (or `POST`) `/v1/namespaces/{ns}/metadata {"pinning": {"replicas": N}}`
(admin key, N 1 to 16 bounded by the plan's `max_pinned_replicas`; `0` or
`null` unpins; `409 conflict` on pod disk over-commit) pins a namespace to
dedicated warm query replicas (#808). The opt-in component
`components/pinned-pool` adds the `kosha-query-pinned` Deployment
(`KOSHA_QUERY_POOL=pinned`, no HPA) and its internal Service, and sets
`KOSHA_PINNED_POOL_URL` on the shared `kosha-query` pods:

- Pinned-pool pods heartbeat into `kosha.pinned_members` and use rendezvous
  (HRW) placement to assign each pinned namespace to `N` pods.
- Pinned namespaces are discovered and warmed 100% locally without any query,
  are exempt from disk LRU eviction and warm budgets, pre-warm new
  flush/compaction segments before manifest switch, and release local cache on
  unpin or reassignment.
- Shared pods route a pinned namespace's `search`/`msearch` only to its
  assigned pinned replicas (round-robin across ready replicas), falling back
  to the shared pool when unreachable (`kosha_pinned_fallback_total`, never
  5xx). Unpinned namespaces never land on the pinned pool.
- Hourly usage snapshots meter `pinned_bytes` (`stored_bytes * replicas`),
  billed as GB-hours (`pinned_byte_hours`) into Stripe invoices and reconciled
  by `/v1/admin/usage/reconcile`. `/metadata` and `/stats` expose `pinning`
  readiness, per-replica state, and `utilization` (queries/s per replica).

Size the pinned Deployment to at least the largest `pinning.replicas` in use.

### Hot-NVMe pinned pool (`components/pinned-pool-nvme`)

To keep large pinned namespaces 100% resident on local NVMe (whole
`inverted.idx`, all `postings-*.bin` shards, `doc_store.bin`, and vector
indexes — eliminating S3 round-trips for unseen terms and cold doc pages),
compose `components/pinned-pool-nvme` right after `components/pinned-pool`:

```yaml
components:
  - ../components/pinned-pool
  - ../components/pinned-pool-nvme
```

It places `kosha-query-pinned` on its own Karpenter NVMe pool
(`kosha.dev/instance-store: nvme-query`, separate from the ingest NVMe pool,
with `requiredDuringSchedulingIgnoredDuringExecution` per-host anti-affinity),
mounts `/var/lib/kosha-cache`, and relies on two-stage boot warm-up
(`KOSHA_WARMUP_BACKGROUND_DEEP=on`) so `/v1/readyz` passes as soon as
`FileClass::Scoring` is local while `Postings`, `DocStore`, and `Vectors`
stream onto NVMe asynchronously in the background. Newly pinned namespaces
automatically trigger background NVMe warming on the next re-warm tick without
a pod restart. See `components/pinned-pool-nvme/karpenter-nodepool.example.yaml`
for a Karpenter v1 `NodePool`/`EC2NodeClass` template.

## Private networking (PrivateLink / PSC)

The opt-in component `components/private-link` and the `k8s/saas-privatelink`
overlay (#807) add internal load balancers for private customer endpoints:
`kosha-private-aws` (internal AWS NLB with PROXY protocol v2 targeting port
`8443` / `KOSHA_PRIVATE_LISTEN_ADDR`) and `kosha-private-gcp` plus the
`kosha-psc` ServiceAttachment (GCP Private Service Connect).

- On port `8443` (`KOSHA_PRIVATE_LISTEN_ADDR`, or main listener with
  `KOSHA_PROXY_PROTOCOL=v2`), `kosha-server` requires a valid PROXY protocol v2
  header and extracts the AWS VPC endpoint ID TLV (`0xEA`, subtype `0x01`).
- Per-organization policies (`network_policy: {private_only, allowed_vpce_ids}`)
  are managed dynamically via `GET`/`POST /v1/admin/orgs/{org}/network-policy`
  (audited in `kosha.audit_log`, cached for `KOSHA_NETWORK_POLICY_CACHE_SECS`).
  Public or non-allowlisted VPCE requests for a private-only org receive
  `403 private_network_required`.
- Static pod-level fallback env vars (`KOSHA_PRIVATE_NETWORK_CIDRS`,
  `KOSHA_PRIVATE_ONLY_TENANTS`, `KOSHA_PRIVATE_CLIENT_IP_HEADER`) remain
  supported; bad CIDRs or private-only tenants with empty CIDRs fail startup.
- Provision the AWS VPC Endpoint Service with the Terraform module in
  `deploy/terraform/privatelink/` and follow the operator + customer runbook in
  [docs/operations/privatelink.md](../docs/operations/privatelink.md).

## Contract with the infra / deploy environment

| Field | In this repo | Provided at deploy time |
|-------|--------------|-------------------------|
| K8s namespace | `kosha` | — |
| ServiceAccount | `kosha` | IRSA annotation |
| Service DNS (client-facing) | `kosha-service.kosha.svc.cluster.local` | — |
| Service DNS (internal, ingest-only) | `kosha-ingest-service.kosha.svc.cluster.local` | — |
| S3 bucket / prefix | — | `KOSHA_S3_BUCKET`, `KOSHA_S3_PREFIX` |
| AWS region | — | `KOSHA_AWS_REGION` (default `us-east-1`) |
| IRSA role ARN | — | `KOSHA_IRSA_ROLE_ARN` |
| Postgres URL / API key | — | `KOSHA_DATABASE_URL`, `KOSHA_API_KEY` |
| EKS cluster name | — | `EKS_CLUSTER_NAME` |

Customer-specific staging/prod wiring (bucket names, role ARNs, cluster
names) lives in **infra Terraform outputs** and **GitHub Environment
secrets** for this repo's deploy workflows — not in these YAML files.

Clients reach Kosha at `http://kosha-service.kosha.svc.cluster.local:8080` —
for both reads and writes; see the split section above for why this hasn't
changed despite Kosha now running as two Deployments.

## The kosha node pool (Karpenter, NVMe instance store)

This section is about the **ingest Deployment only** (`base/deployment.yaml`,
`role: ingest`). The query tier (`base/deployment-query.yaml`) deliberately
does not use this pool or a hostPath cache — see the split section above.

The ingest pod runs on a dedicated Karpenter pool whose nodes have a local
NVMe instance store, formatted and mounted at `/var/lib/kosha-cache` by the
`EC2NodeClass` user-data. `base/deployment.yaml` is pinned to that pool:

- `nodeSelector: kosha.dev/instance-store: nvme` — the label is unique to
  the pool
- toleration for `dedicated=kosha:NoSchedule` — the pool's taint keeps
  everything else off it
- the `cache` volume is a `hostPath` on `/var/lib/kosha-cache`, mounted at
  `/var/cache/kosha` (so `KOSHA_DATA_DIR` / `KOSHA_CACHE_DIR` in the
  ConfigMap are unchanged)

Consequences worth knowing:

- **`strategy: Recreate`.** Two ingest pods must never share a node, or a
  rolling update's surge pod would write the same host directory as the
  outgoing pod. Recreate costs a few seconds of downtime per deploy; this
  Deployment stays a single replica permanently — see the split section
  above for why (uncoordinated segment-counter writes, not just a
  hostPath scheduling detail). The historical note this replaced said "if
  Kosha ever needs >1 replica, add pod anti-affinity instead" — that's now
  answered by the query tier existing as a *separate* Deployment with its
  own `preferredDuringSchedulingIgnoredDuringExecution` anti-affinity
  (`deployment-query.yaml`), not by scaling this one.
- **Cache capacity is the node's, not the pod's.** hostPath usage is not
  tracked by the kubelet, so `ephemeral-storage` requests/limits are sized
  for the container filesystem only (logs, `/tmp`) — deliberately small, so
  scheduling isn't constrained against the node's small root EBS volume.
  Sizing the cache means choosing instance types in the `NodePool`.
- **The cache survives pod restarts, not node replacement.** Contents are
  rebuildable from the Postgres manifest + S3 segments, so a Karpenter node
  swap costs a cold hydration, not data. The exception is the default local
  WAL (`data_dir/_wal`): acknowledged but unflushed writes are lost with the
  node. Set `KOSHA_WAL_MODE=s3` on the ingest Deployment to keep the WAL in
  the bucket instead (see [docs/reference/auth.md](../docs/reference/auth.md#s3-wal-kosha_wal_modes3), "S3 WAL").
- **Prod needs the same pool before it deploys.** These constraints live in
  `base/`, so `k8s/prod` inherits them; without the label and taint on the
  prod cluster, the pod sits `Pending` forever.

## Voluntary disruption (Karpenter)

All three Deployments carry the pod annotation
`karpenter.sh/do-not-disrupt: "true"` (Karpenter v1; the v0.x name
`karpenter.sh/do-not-evict` is no longer read). Karpenter then never picks
the pod's node for consolidation, and not for drift unless the NodePool
sets `terminationGracePeriod`. It does not stop:

- **Node expiry** (`expireAfter` on the NodePool) is forceful: Karpenter
  taints the node `karpenter.sh/disrupted:NoSchedule`, drains its other
  pods and waits for these. With a `terminationGracePeriod` on the NodePool
  it deletes them when that runs out; without one it waits until something
  else deletes them. Karpenter's disruption docs warn against `expireAfter`
  without `terminationGracePeriod` when do-not-disrupt pods exist: it
  "can result in partially drained nodes stuck in the cluster". For ingest,
  see below: never leave an expiring node to the next deploy.
- **Node auto repair** of an unhealthy node, **spot interruption** and
  instance failure.
- Deploys, `kubectl scale`, HPA scale-down and `kubectl drain`: they delete
  or evict pods directly, without Karpenter. `scripts/kosha_cluster.py
  upgrade` scales and sets images, never evicts, so neither this annotation
  nor a PodDisruptionBudget changes it.

Why each role has it:

- **Ingest** is the single writer: a move stops writes until the pod is
  back, and with the default local WAL loses acknowledged but unflushed
  writes along with the old node.
- **Indexer**: each eviction stops the pod. SIGTERM lets the segment build
  or merge group in flight finish within `KOSHA_HTTP_SHUTDOWN_GRACE_SECS`
  (25 s by default, inside the default 30 s `terminationGracePeriodSeconds`)
  and starts no other; a build that cannot finish in time is abandoned and
  the next pod starts it again. The Postgres pools reopen. Staging evicted it four times in
  about an hour for `Underutilized` before this. Nothing acknowledged is
  lost: its inputs are S3 segments and the S3 WAL. A PodDisruptionBudget
  does not prevent this: it limits how many indexer pods are evicted at
  once, not which, so with any replica count (the HPA runs 1 to 4; prod's
  floor is 4) Karpenter still evicts them one by one and each eviction
  still stops that pod's builds.
- **Query**: a replacement pod starts with an empty cache.

Cost: the node under each such pod is never consolidated, so it stays even
when its other pods could be packed elsewhere: at most one node per pod, and
none extra when the pod shares a node with another pinned pod.

**Replacing a node under ingest.** Use this whenever the ingest node is
expiring or already marked for disruption (`karpenter.sh/disrupted` taint),
has drift pending (an AMI or NodePool change), or has an instance
retirement notice. Do not leave it to the next deploy: once the node is
tainted, the deploy's `rollout restart` (Recreate) starts ingest on another
node, and with a local WAL the acknowledged writes not yet flushed stay
behind on the old node and are lost. Do it as its own step:

1. With a local WAL (`KOSHA_WAL_MODE` not `s3`): stop writes to the cell
   and flush every namespace (`POST /flush`) so the WAL checkpoint covers
   every record. With the S3 WAL, skip this: the replacement replays the
   stream.
2. `kubectl cordon <node>` (Karpenter's taint does the same on a node it is
   already disrupting) so the new pod cannot land back on it, then
   `kubectl -n kosha delete pod -l app=kosha,role=ingest`. Karpenter starts
   a node for the pending pod; the cold restore can take minutes (see the
   startup probe in `base/deployment.yaml`).
3. Wait for `kosha_cluster.py status` to report the cell healthy and resume
   writes. The old node now holds no do-not-disrupt pod, so Karpenter
   finishes its disruption, or, for a cordoned node it was not disrupting,
   removes it as empty (for example, a NodePool with `WhenEmpty`
   consolidation, as Decover's staging kosha pool has).

For an indexer or query node, `kubectl cordon` and delete the pod; no write
step is needed.

## Encryption at rest

Both places tenant data rests must be encrypted. The full reference (env
vars, which key an object uses, key rotation) is in
`docs/configuration.md`, "Encryption at rest".

**S3.** Set `KOSHA_S3_SSE=aws:kms` (and optionally
`KOSHA_S3_SSE_KMS_KEY_ID`, `KOSHA_S3_SSE_BUCKET_KEY=true` and per-tenant
`KOSHA_S3_TENANT_KMS_KEYS` / `KOSHA_S3_TENANT_KMS_KEYS_FILE`) in the
ConfigMap; see the commented example in `base/configmap.yaml`. A key on the
control-plane tenant record (`kosha.tenants.kms_key_id`) takes precedence over
the configured tenant map. Every pod
that reads or writes S3 (ingest, query, indexer, the GC CronJob and
`migrate`) runs as the `kosha` service account, so its IRSA role needs KMS
access to every key in use, the old key included until a rotation's hard
cutover is done:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "KoshaSegmentKms",
      "Effect": "Allow",
      "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
      "Resource": [
        "arn:aws:kms:us-east-1:111122223333:key/DEFAULT-KEY-ID",
        "arn:aws:kms:us-east-1:111122223333:key/TENANT-KEY-ID"
      ],
      "Condition": {
        "StringEquals": { "kms:ViaService": "s3.us-east-1.amazonaws.com" }
      }
    }
  ]
}
```

Each key's policy must also allow that role (or delegate to IAM). With S3
Bucket Keys on, KMS sees the bucket ARN rather than the object ARN in the
encryption context, so a key policy that conditions on
`kms:EncryptionContext:aws:s3:arn` must name the bucket. A misconfigured key
shows up as `AccessDenied` on the first upload or hydration after the
rollout, so roll out to stage first.

**Local disk.** The ingest pod's NVMe instance store
(`/var/lib/kosha-cache`) is encrypted by the hardware on Nitro instance
types, with a per-instance key destroyed when the instance stops, so keep
the `NodePool` to Nitro types. The query and indexer pods' `emptyDir`
caches and every node's root volume are EBS: enable EBS encryption by
default for the account, and set `encrypted: true` in the `EC2NodeClass`
`blockDeviceMappings`. A PVC-backed cache needs an encrypted StorageClass:

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: kosha-encrypted-gp3
provisioner: ebs.csi.aws.com
parameters:
  type: gp3
  encrypted: "true"
  # Optional: a customer-managed key instead of aws/ebs.
  # kmsKeyId: arn:aws:kms:us-east-1:111122223333:key/EBS-KEY-ID
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
```

## Encryption in transit

The reference for every setting is `docs/configuration.md`, "TLS between
pods", "TLS to Postgres" and "TLS to S3". Neither is turned on by the stage or prod
overlays; turning them on is a per-cluster step.

**Between pods.** `components/internal-tls` is an opt-in kustomize
component. It sets the `KOSHA_TLS_*` and `KOSHA_INTERNAL_TLS*` values in the
ConfigMap (HTTPS on port 8080, mTLS on `/internal/*`, HTTPS for peer
hydration and write forwarding), switches `KOSHA_INGEST_HOST` on the query
tier to `https://`, patches the readiness, startup and liveness probes
of all three Deployments to `scheme: HTTPS`, and adds the
`prometheus.io/scheme: https` pod annotation. Setting the certificate
variables without the probe change makes every probe fail, so use the
component rather than editing the ConfigMap. To include it from an overlay:

```yaml
# k8s/<overlay>/kustomization.yaml
resources:
  - ../base
components:
  - ../components/internal-tls
```

Before applying it:

1. Create the `kosha-internal-tls` Secret (`tls.crt`, `tls.key`, `ca.crt`)
   in the `kosha` namespace. `base/certificate-internal-tls.example.yaml`
   is a cert-manager example. The Deployments already mount it at
   `/etc/kosha/tls`.
2. Move every other client of port 8080 to `https://` in the same change:
   HTTPS is per port, so a pod with a certificate no longer answers plain
   HTTP. The component switches `base/cronjob-segment-gc.yaml` to HTTPS and
   mounts the CA for it. It does not patch `stage/cronjob-compaction.yaml`
   (switch its `curl` URL to `https://` and add `--cacert` with the Secret
   mounted). Outside this repo, that is every service calling `kosha-service`;
   add their hostnames to the certificate SANs.
3. Check the Prometheus scrape job. `/metrics` is on the same port, so it
   is HTTPS-only too (it needs no client certificate). The component adds
   `prometheus.io/scheme: https` next to the existing `prometheus.io/*`
   annotations, but that only takes effect if the scrape job relabels
   `__meta_kubernetes_pod_annotation_prometheus_io_scheme` onto
   `__scheme__`, and the job must be able to verify the certificate: give
   it the internal CA (`tls_config.ca_file`, with
   `server_name: kosha-internal` since pods are scraped by IP) or set
   `insecure_skip_verify: true`. A job that keeps scraping `http://` fails
   every scrape while the pods stay Ready, so watch `up` for the Kosha
   targets after the rollout.
4. Expect forwarded writes to fail while the rollout has ingest and query
   pods on different schemes. Peer hydration falls back to S3 instead.

The migrate Jobs (`base/job-migrate-namespace.yaml`,
`stage/es-to-kosha-migration-job.yaml`) and the usage reconciliation CronJob
(`base/cronjob-usage-reconcile.yaml`, #348) read the same ConfigMap but do not
need the `kosha-internal-tls` Secret: they make no pod-to-pod connection
and read only the `KOSHA_INTERNAL_TLS` mode, to apply the Postgres rule
below.

The component sets `KOSHA_INTERNAL_TLS=on`. Once every pod is on TLS, patch
it to `required` in the overlay so a pod with a plaintext hop refuses to
start.

**To Postgres.** The connection is encrypted by the URL in `kosha-secret`
(`database-url`, from the `KOSHA_DATABASE_URL` Environment secret), not by
a ConfigMap value:

    postgres://kosha:<password>@<host>:5432/kosha?sslmode=verify-full&sslrootcert=/etc/kosha/pg/ca.crt

`sslrootcert` is the CA that signed the database's certificate, mounted
into every pod that has `DATABASE_URL` (the three Deployments and the
migrate Jobs), for example from a ConfigMap:

```yaml
# overlay patch, per Deployment
spec:
  template:
    spec:
      containers:
        - name: kosha
          volumeMounts:
            - name: pg-ca
              mountPath: /etc/kosha/pg
              readOnly: true
      volumes:
        - name: pg-ca
          configMap:
            name: kosha-pg-ca   # key: ca.crt
```

`sslmode=require` encrypts without verifying the server and needs no CA.
With `KOSHA_INTERNAL_TLS=required`, a URL whose `sslmode` is anything else
than `require`, `verify-ca` or `verify-full` stops the pod at startup.

## Deploying

### Fresh install on an existing cluster

Use `scripts/kosha_cluster.py` from this checkout with Python 3.10+ and
`kubectl`. Before installing:

- Set up a kubeconfig context and permissions to deploy the base manifests.
  The cluster needs the [Kosha NVMe node pool](#the-kosha-node-pool-karpenter-nvme-instance-store)
  for ingest. The base manifests include the query PodDisruptionBudget, so
  the deploying identity also needs `policy/poddisruptionbudgets` (see
  `base/rbac-query-pdb.yaml`), and the three query replicas need schedulable
  capacity in three availability zones, or the install waits on the query
  rollout ([HA deployment](../docs/high-availability.md)).
- Provision an empty Postgres database and an unused S3 bucket/prefix.
  Give the Kosha service account access to S3 (and KMS if required). On
  EKS with IRSA, pass the role ARN below; the role must trust
  `system:serviceaccount:kosha:kosha` in this cluster. Leave creation of
  that service account to the installer.
- In namespace `kosha`, provision the Secret `kosha-secret` with keys
  `database-url` and `bootstrap-api-key` using your usual secret tooling.
  Add `admin-bootstrap-key` too: the installer wires it into every Deployment as
  `KOSHA_ADMIN_API_KEY`, the admin bootstrap credential for `/v1/admin/*`
  (without it those routes stay disabled). It is separate from
  `admin-api-key`, the segment-GC credential, which may be a revocable
  per-operator credential. The installer neither creates
  nor overwrites that Secret.

```sh
python3 scripts/kosha_cluster.py --context customer-eks install \
  --image "decoverai/kosha:${KOSHA_RELEASE_TAG}" \
  --s3-bucket customer-kosha --s3-prefix segments/ --aws-region us-east-1 \
  --irsa-role-arn arn:aws:iam::123456789012:role/kosha \
  --confirm-empty-storage
python3 scripts/kosha_cluster.py --context customer-eks status
```

Set `KOSHA_RELEASE_TAG` to a published tag or specify the image by digest.
The installer creates the `k8s/base` workloads and supporting resources
with cluster-specific S3, image, and optional IRSA settings, then waits
for ingest, query, and indexer to roll out. `status` is a read-only snapshot
of the three Deployments' images and readiness counts.

**Install only.** The command refuses to run if any Kosha Deployment
already exists, including after a partial install. Do not use it with
storage from a previous installation, even on a new Kubernetes cluster:
`--confirm-empty-storage` is your confirmation, not a storage check. To move
a running stack to a new release use `upgrade` (below); it follows the
[manifest and WAL compatibility rules](../docs/reference/auth.md#s3-wal-kosha_wal_modes3)
in the main README. Old binaries cannot read the new formats, so it refuses
rollbacks.

### Multi-tenant SaaS cells

Kosha's deployment model is multi-tenant SaaS
([decision record](../docs/deployment-model.md)). A **cell** is one stack
built from `k8s/saas`, shared by many organizations and tenants. Add capacity
by scaling a cell or adding another cell, never by installing a stack per
customer.

**What the overlay sets.** `k8s/saas` is `base` plus
`components/internal-tls` and:

| Concern | Setting |
| --- | --- |
| Tenant quotas | `KOSHA_TENANT_LIMITS_FILE` = `tenant-limits.json` (ConfigMap `kosha-saas-plans`), default plan `saas-default` |
| Fair admission | `KOSHA_SEARCH_QUEUE_DEPTH_PER_TENANT=8`, `KOSHA_ADMISSION_TENANT_SHARES=on` |
| Public API | `KOSHA_LEGACY_ROUTES=off` (list holdouts in `KOSHA_LEGACY_ROUTES_TENANTS`) |
| TLS between pods | `KOSHA_INTERNAL_TLS=required`, HTTPS probes and ingest forwarding |
| Encryption at rest | `KOSHA_S3_SSE=aws:kms`, bucket keys on; per-tenant keys from `kosha.tenants.kms_key_id` (or `KOSHA_S3_TENANT_KMS_KEYS_FILE`) |
| Durability | `KOSHA_WAL_MODE=s3` |
| Metering and billing | `KOSHA_USAGE_METERING`, `KOSHA_BILLING` (Stripe), `KOSHA_BILLING_SCHEDULER`; catalog `billing-plans.json`; `kosha-usage-reconcile` CronJob unsuspended |
| Console | `KOSHA_CONSOLE=on`, `KOSHA_SIGNUP=off` until a mailer (`KOSHA_MAILER=smtp`) and paid plans exist |
| Roles and HA | ingest (1, `Recreate`), query (3 to 12 via HPA, zone spread, PDB `minAvailable: 2`), indexer (1) |

`billing-plans.json` holds the launch prices (`unpaid` default plan, then
`launch`, `scale`, `enterprise`; see the decision record), and the
`saas-default` limits are conservative guardrails. Edit them in place; pods
reload both files without a restart. A catalog that uses `minimum_cents` or
the `billable_*` meters needs a binary with #615-#618: roll the binary out
before the file.

**Before installing**, in addition to the [fresh-install
prerequisites](#fresh-install-on-an-existing-cluster):

- `kosha-secret` must hold `database-url` (with `sslmode=verify-full`,
  see "Encryption in transit" above; put its CA in ConfigMap `kosha-pg-ca`,
  key `ca.crt`, which the overlay mounts at `/etc/kosha/pg` in the
  Deployments and the reconcile CronJob), `bootstrap-api-key`,
  `admin-bootstrap-key`, `internal-api-key`, `stripe-api-key` and
  `stripe-webhook-secret` (a new tenant moves off the `unpaid` plan only when
  Stripe's `checkout.session.completed` webhook arrives). Optional:
  `console-secret-key` (organization OIDC secrets).
- `admin-bootstrap-key` is the **admin bootstrap credential**: the overlay
  sets it as `KOSHA_ADMIN_API_KEY` on every Deployment, and it is the only
  way into `/v1/admin/*` on a fresh cell. The segment-GC CronJob reads
  `admin-api-key` instead; give it its own operator credential (or the same
  value as `admin-bootstrap-key` until operator credentials exist), so
  revoking a GC credential never leaves it accepted as the bootstrap key. The
  `deploy-eks` action writes `admin-api-key` on every deploy: the
  `kosha_gc_api_key` input when set, otherwise the admin bootstrap key. A
  value set by hand is overwritten, so pass an operator credential through
  that input. Use it to create per-operator credentials
  (`POST /v1/admin/operators`) for people and automation, then set
  `KOSHA_ADMIN_BOOTSTRAP_KEY=disabled` in `kosha-config` and keep the shared
  key only for break-glass (see `docs/configuration.md`).
- `kosha-internal-tls` must hold `tls.crt`, `tls.key` and `ca.crt`
  (`base/certificate-internal-tls.example.yaml`).
- The IRSA role needs `kms:GenerateDataKey` and `kms:Decrypt` on the default
  key and every per-tenant key.

The installer checks the Secret key names (never their values) before
creating anything.

```sh
python3 scripts/kosha_cluster.py --context saas-cell-1 install --overlay saas \
  --image "decoverai/kosha:${KOSHA_RELEASE_TAG}" \
  --s3-bucket example-kosha-cell-1 --s3-prefix segments/ --aws-region us-east-1 \
  --irsa-role-arn arn:aws:iam::123456789012:role/kosha \
  --console-public-url https://console.example.com \
  --billing-return-url https://example.com/dashboard/billing \
  --kms-key-id alias/kosha-cell-1 \
  --confirm-empty-storage
```

`--billing-return-url` sets `KOSHA_BILLING_RETURN_URL`, where Stripe sends a
user back after checkout or the portal. Without it self-service checkout is
off, and with the launch catalog no new tenant could ever start.

**Bringing up a cell, end to end** (stage first, then prod):

1. Postgres: give the cell its own database and role on the shared instance,
   never the instance's default database or superuser. As an admin:
   `CREATE ROLE kosha LOGIN PASSWORD '...'; CREATE DATABASE kosha OWNER kosha;`.
   `database-url` is then `postgres://kosha:...@<host>:5432/kosha?sslmode=verify-full`
   with the RDS CA bundle in ConfigMap `kosha-pg-ca`. The server runs its
   migrations into the `kosha` schema of that database.
2. Stripe: create the webhook endpoint `https://<cell API host>/v1/billing/webhooks/stripe`
   with the events listed under "Webhooks" in
   [configuration](../docs/configuration.md#billing), and put its signing
   secret in `stripe-webhook-secret` next to `stripe-api-key` (test-mode keys
   on stage, live keys on prod).
3. `kosha-secret`, `kosha-internal-tls`, then `install --overlay saas` as above.
4. Check the gate with a throwaway tenant:

   ```sh
   KOSHA_HOST=https://<cell API host> KOSHA_ADMIN_KEY=<admin credential> \
     python3 scripts/saas_checkout_gate.py
   ```

   It shows a new tenant refused with 402, opens a Stripe Checkout URL for a
   test card, waits for the webhook to move the tenant to `launch`, and checks
   that a write and a search then succeed.

**Production SaaS cell (`us-east-1`, #631).** Follow the exact same steps as
stage on the prod EKS cluster (`us-east-1`), with production credentials and
observability wired before opening public sign-up:

1. **Stripe live keys:** configure the prod webhook endpoint
   `https://api.getkosha.dev/v1/billing/webhooks/stripe` in Stripe live mode and
   store the live `stripe-api-key` (`sk_live_...`) and `stripe-webhook-secret`
   (`whsec_...`) in `kosha-secret` alongside the prod RDS `database-url`
   (`sslmode=verify-full` + `kosha-pg-ca`), `bootstrap-api-key`,
   `admin-bootstrap-key`, and `internal-api-key`.
2. **Install the cell:** run `scripts/kosha_cluster.py --context <prod-eks> install --overlay saas`
   with the prod S3 segment bucket (`us-east-1`), prod IRSA role, prod KMS key,
   `--console-public-url https://app.getkosha.dev`, and
   `--billing-return-url https://app.getkosha.dev/dashboard/billing`.
3. **Sandboxed ingest worker (`k8s/ingest-worker`):** deploy the dedicated
   `kosha-ingest-worker` pod (`kustomize build k8s/ingest-worker`) with its own
   `ServiceAccount` (`kosha-ingest-worker`) whose IRSA role grants access ONLY
   to the upload bucket (never the segment bucket), and `kosha-ingest-worker-secret`
   holding `mcp-internal-token` (no Postgres `DATABASE_URL`, no admin key).
4. **Dashboards, alerts and runbooks:** load
   [docs/operations/alerts.yml](../docs/operations/alerts.yml) into Prometheus
   (validated with `promtool check rules` / `promtool test rules`), provision
   the Grafana panels and on-call/status-page setup from
   [docs/operations/managed-service.md](../docs/operations/managed-service.md).
5. **Release gates:** run both end-to-end gate scripts against prod with a
   throwaway tenant before opening sign-up:

   ```sh
   KOSHA_HOST=https://api.getkosha.dev KOSHA_ADMIN_KEY=<admin credential> \
     python3 scripts/saas_checkout_gate.py

   KOSHA_MCP_URL=https://mcp.getkosha.dev KOSHA_MCP_TOKEN=<access token> \
     python3 scripts/saas_mcp_gate.py
   ```

**Onboarding a tenant** goes through the cell's control plane, never a new
cluster: self-service through the console once sign-up is open, or an
operator calls `POST /v1/admin/orgs`, then `.../projects`, `.../tenants` and
`.../tenants/{tenant}/api-keys` ([organizations](../docs/organizations.md)).
Plans and per-tenant KMS keys are set on the tenant through the same APIs.

**Upgrading a cell.** `upgrade` moves every role to one release:

```sh
python3 scripts/kosha_cluster.py --context saas-cell-1 upgrade \
  --image "decoverai/kosha:${KOSHA_RELEASE_TAG}" --dry-run   # print the plan
python3 scripts/kosha_cluster.py --context saas-cell-1 upgrade \
  --image "decoverai/kosha:${KOSHA_RELEASE_TAG}"
```

It enforces the [manifest/WAL rules](../docs/reference/auth.md#s3-wal-kosha_wal_modes3):

- It refuses a lower release tag than the running one (old readers cannot
  read the manifest object or v2/v3 WAL frames). Digests and non-semver tags
  need `--confirm-forward-only`.
- It refuses mixed images unless they are a resumable state with readers at
  least as new as the writer (an interrupted run, or a failed ingest release
  being fixed forward), refuses a query tier that is not fully rolled out,
  and requires ingest to run one replica with `Recreate` (one WAL writer).
- It refuses a local WAL (`KOSHA_WAL_MODE` not `s3`) unless
  `--allow-local-wal` confirms the ingest pod keeps its node and WAL directory.
  The check reads `configmap/kosha-config`, not the running ingest pod, so
  never change the WAL mode in the same step as an upgrade (see below).
- Order: stop the indexer (it also writes manifests), roll query, then
  ingest, then restart the indexer on the new image and move CronJobs on the
  old image. Readers are always at least as new as the writer.
- A failed query rollout is undone (nothing has written new formats yet). A
  failed ingest rollout is not rolled back: fix forward by rerunning
  `upgrade` with the same or a newer fixed release. A rerun also restores a
  stopped indexer and CronJobs left on another tag.

#### Switching the WAL mode

Change `KOSHA_WAL_MODE` as its own drained step, never together with an image
upgrade. `upgrade` only sees the ConfigMap: if it says `s3` while the ingest
pod still runs a local WAL, the upgrade restart could come back elsewhere and
lose acknowledged writes that were never flushed.

1. Stop writes to the cell and flush every namespace (`POST /flush`) so the
   WAL checkpoint covers every record. For local → s3, first check that the
   ingest node is not being disrupted (no `karpenter.sh/disrupted` taint,
   not cordoned: `kubectl describe node <node>`); if it is, the restart
   below lands elsewhere and cannot copy the local WAL. Wait for the node
   replacement in "Replacing a node under ingest" first.
2. Change `KOSHA_WAL_MODE` in `kosha-config` and restart ingest on the
   **current** release (`kubectl -n kosha rollout restart deployment/kosha`).
   For local → s3 the pod must come back on the same node: on first start it
   copies the local `_wal` into the S3 stream. For s3 → local, check the
   stream is empty first (see [docs/reference/auth.md](../docs/reference/auth.md#s3-wal-kosha_wal_modes3), "S3 WAL").
3. Wait for `kosha_cluster.py status` to report the cell healthy and resume
   writes.
4. Only then run `upgrade`.

Changing a segment format setting (`KOSHA_POSTINGS_WRITE_VERSION`,
`KOSHA_VECTOR_QUANTIZATION`, ...) is a separate step after the upgrade: see
the rollout and rollback gates in [configuration](../docs/configuration.md).

**Fleet health.** `status` is read-only and takes one `--context` per cell:

```sh
python3 scripts/kosha_cluster.py --context saas-cell-1 --context saas-cell-2 status
python3 scripts/kosha_cluster.py --context saas-cell-1 status --json
```

Per cell it reports each role's image and ready/desired replicas, CronJob
suspension and last success, HPA and PDB state, and problems (a role not
ready, roles on different images, an unreachable cluster). It exits 1 if any
cell is unhealthy, so it can gate a fleet-wide rollout.

BYOC and dedicated clusters are deferred: there is no Terraform for customer
cloud accounts. See the decision record for how they stay possible.

### Stage and production workflows

`.github/workflows/release.yml` / `deploy.yml` call
`.github/actions/deploy-eks`, which:

1. Reads Environment secrets (DB URL, API key, S3, IRSA, cluster)
2. `kustomize edit set image` + applies `kosha-secret` via `kubectl apply --server-side` (never client-side `apply`, so `last-applied-configuration` never carries secret values)
3. Patches ConfigMap / ServiceAccount with the env-specific S3 + IRSA values
4. `kubectl apply -k` and rolls out **both** `deployment/kosha` (ingest) and
   `deployment/kosha-query` (query) in namespace `kosha`, waiting on each in
   turn — a failed rollout on either one fails the deploy.

### Sized posting shards (`KOSHA_POSTING_SHARD_LAYOUT`)

`KOSHA_POSTING_SHARD_LAYOUT=sized` (#849) makes a small segment write one or a
few posting shards instead of 256 (a 1,000-document flush: ~10 objects instead
of ~265). It is set only on the segment **writers**: `deployment/kosha`
(ingest, WAL flush) and `deployment/kosha-indexer` (compaction). Query pods
never write a segment and read both layouts, so they need no setting.

| Overlay | State | Why |
|---------|-------|-----|
| `stage` | **on** (`stage/deployment-writers-posting-layout-patch.yaml`) | Every pod runs `:main`, which has the sized reader (#849, merge `1f725d0c`). |
| `prod`, `4pc` (built on `prod`), `saas` | off | Deployed from `v*` tags, and no tag contains #849 yet: v0.6.1 predates it, and v0.6.2/v0.6.3 are hotfixes cut from a branch without it. Those readers reject sized segments. |
| `ingest-worker` | n/a | Writes through the Kosha HTTP API; it never builds a segment. |

**It is a one-way door for the reader.** A pod running a release without
#849 fails every search that reads a sized segment (`503 hydration_failed`,
logged as `unsupported shard count`). Setting `fixed` again stops new sized
segments but does not rewrite existing ones (compaction may never merge a
namespace's lone or small segments), so roll back the setting, never the
reader. Before deploying any image older than #849 to a cluster that ever ran
`sized`, run the check against that cluster's segment bucket and prefix (the
`KOSHA_S3_BUCKET` / `KOSHA_S3_PREFIX` the deploy job writes into
`kosha-config`):

```bash
python3 scripts/sized_posting_segments.py --bucket <segment-bucket> --prefix <prefix>
# exits 0 and prints "0 sized segments of N footers ..." only when it is safe
```

Enabling it in `prod` / `saas` / `4pc` is a separate change, in this order:

1. Every Kosha pod of that cell (`kosha-query`, `kosha`, `kosha-indexer`,
   and `kosha-query-pinned` where the pinned pool is used) runs a release
   that contains #849, i.e. the first `v*` tag cut from `main` at or after
   `1f725d0c` (v0.7.0 per `CHANGELOG.md`; no such tag exists on 2026-12-05).
   Check with
   `kubectl -n <ns> get deploy -o custom-columns=NAME:.metadata.name,IMAGE:.spec.template.spec.containers[0].image`.
2. No further hotfix will be cut from a pre-#849 branch for that cell. A
   hotfix tag deploys its own (older) reader to every pod; once sized
   segments exist that release fails searches.
3. Only then add the writer patch to the overlay, in a later release than
   the one in step 1. Shipping the flag in the same release as the reader
   does not work: the deploy restarts the writers before every query pod has
   rolled, so old query pods would meet new sized segments mid-rollout.

### Holding staging deploys during a test run

Every push to `main` redeploys staging (`release.yml` → `deploy-staging`),
which restarts every kosha pod and replaces any test build deployed by hand.
To keep a benchmark or staging test from being restarted mid-run, hold the
automatic deploy (kubectl context on the staging cluster):

```bash
scripts/staging_hold.sh on 4h "load test run 12"   # 90m, 4h ...; default 4h, max 12h
scripts/staging_hold.sh status
scripts/staging_hold.sh off                         # as soon as the run ends
```

A hold is the ConfigMap `kosha-deploy-hold` in namespace `kosha`
(`until` in RFC 3339 UTC, `reason`, `by`). While it is active, the
release still builds and pushes `:main` (the `build-amd64` / `merge` jobs),
but `deploy-staging` skips the `kubectl apply` / rollout and succeeds with a
"staging deploy held" warning. Holds end by themselves: past `until` they are ignored,
and a hold whose `until` is more than 12h away (a hand-edited ConfigMap) is
ignored with a warning, so a forgotten hold cannot block deploys for more
than 12h. Renew with `on` if a run needs longer.

- Only the automatic deploy honours a hold. A manual "Deploy to EKS"
  (`deploy.yml`) run always deploys — that is how a test branch is put on
  staging during a hold. Production deploys are unaffected.
- A held deploy is not retried. After `off`, staging stays on the build it
  had until the next push to `main`. To deploy `main` right away, run
  `gh workflow run deploy.yml -R decover-tech/kosha --ref main -f environment=staging`.
  Do not re-run an older held job: it checks out that run's commit (its
  `k8s/stage` manifests) but resolves `:main` at run time, pairing old
  manifests with a newer image.
- If the job cannot read the ConfigMap (RBAC, API error), it fails instead
  of deploying through a hold it could not see.

### Required GitHub Environment secrets

| Secret | Purpose |
|--------|---------|
| `AWS_GITHUB_ROLE_ARN` | OIDC deploy role |
| `KOSHA_DATABASE_URL` | Postgres URL for control plane. Staging points at the in-cluster Postgres StatefulSet in `decoverai-services` (`postgres-service.decoverai-services.svc.cluster.local:5432/kosha`, not the old RDS instance) — see backend's `deployments/k8s/base/postgres.yaml`. Cross-namespace, so the FQDN is required; the bare `postgres-service` short name won't resolve from the `kosha` namespace. |
| `KOSHA_API_KEY` | Bootstrap tenant API key (tenant `default`). Admin and peer access use the separate `KOSHA_ADMIN_API_KEY` / `KOSHA_INTERNAL_API_KEY`. The base Deployments read `KOSHA_INTERNAL_API_KEY` from the optional `kosha-secret` key `internal-api-key`; until it is set, query pods serve searches with `eventual` consistency (#255). The server refuses to start when no credential is configured at all. |
| `KOSHA_S3_BUCKET` | Segment bucket name |
| `KOSHA_GC_GRACE` / `KOSHA_GC_ORPHAN_GRACE` | Segment GC (#239): how long a retired segment (default `1h`) or a never-referenced orphan (default `24h`) stays in S3 before `POST /v1/admin/gc` deletes it. `KOSHA_LOCAL_GC_GRACE` (default `5m`) is the same for local disk. |
| `KOSHA_S3_PREFIX` | Key prefix (e.g. `segments/`) |
| `KOSHA_IRSA_ROLE_ARN` | `eks.amazonaws.com/role-arn` value |
| `EKS_CLUSTER_NAME` | Target EKS cluster |
| `KOSHA_AWS_REGION` | Optional, default `us-east-1` |

`rbac.yaml` is a one-time, human-reviewed bootstrap per cluster
(`kubectl apply -f k8s/base/rbac.yaml`).

## Migrating data from OpenSearch → Kosha

`k8s/stage/es-to-kosha-migration-job.yaml` is a one-shot direct backfill
(DESIGN.md §14). Apply by hand after the `:main` image containing migrate
is deployed:

    kubectl apply -f k8s/stage/es-to-kosha-migration-job.yaml
    kubectl logs -n kosha -f job/es-to-kosha-migration

Notes:

- **Scheduling:** the Job has *no* nodeSelector/toleration for the kosha
  pool, on purpose — it uses its own `emptyDir` scratch, and sharing the
  pool's `/var/lib/kosha-cache` would mean writing the live server's data
  directory. It therefore needs some other schedulable nodegroup in the
  cluster. If the kosha pool is now the only one, add the toleration +
  nodeSelector to `scripts/gen_es_migration_job.py` and drop the Job's
  `ephemeral-storage` request to fit the node's root EBS volume (its
  `emptyDir` is kubelet-root-backed, *not* the NVMe mount).
- **IAM prerequisite:** the `kosha` service account IRSA already writes S3;
  it must also allow `es:ESHttp*` on the staging OpenSearch domain. Without
  that policy the Job fails immediately with an explicit 403.
- `DATABASE_URL` comes from `kosha-secret`; S3/data-dir settings come from
  `kosha-config`. No Kosha API key is needed because this bypasses HTTP.
- A full run **replaces** the namespace manifest with newly-built segments
  (segment IDs continue past any prior/partial run). Old S3 segments become
  unreferenced; segment GC (`POST /v1/admin/gc`, or the suspended
  `kosha-segment-gc` CronJob) deletes them once they are older than
  `KOSHA_GC_ORPHAN_GRACE` (default 24h). Run it with `"dry_run": true`
  first to see what it would delete. During migration, the
  namespace is only partially populated, so keep Sage reads on OpenSearch
  until the Job completes. No restart is needed afterwards: query pods pick
  up the published manifest within `KOSHA_MANIFEST_REFRESH_MS` (default
  500 ms); check `manifest_version` / `manifest_lag_seconds` for the
  namespace in `GET /v1/stats` on a query pod to confirm.
- **Delta catch-up** (missing ids only): pass `--ids-file /path/ids.txt`
  (one OpenSearch `_id` per line). This implies `--append` — new segments are
  added to the existing manifest without wiping prior data. Prefer this over
  re-indexing ids that already exist.
- Use `POST /exists` `{"namespace","ids"}` to compute a missing-id set for
  `--ids-file`. Prefer `POST /replace` for partial field merges; `/index`
  upserts the full document by id.
- For a 500-document smoke test, run one alias into a scratch namespace by
  adding `--limit 500 --namespace migration-smoke` and retaining exactly one
  `--index`.
- Regenerate the manifest after CLI/Job changes with
  `make migration-job-manifest MIGRATION_INDICES="<index> ..."` (the exact
  index names or aliases to copy; nothing is defaulted). OpenSearch host/IAM
  for that Job are environment-specific — edit or regenerate before use.
- To copy through the public `/v1` API instead (no S3 or Postgres access),
  use `scripts/copy_es_to_kosha.py`; see
  [docs/migration/from-elasticsearch.md](../docs/migration/from-elasticsearch.md).

## Migrating pre-#262 namespaces

Since #262 every client namespace resolves to `<tenant>/<name>`, and the
segment prefix in S3 embeds that id. Namespaces written before #262 live
under bare ids (`paragraph_index_hnsw`, the bench corpora) that no tenant
can address. A server booting on such a control plane logs:

    WARN: 2 namespace(s) predate tenant scoping (#262) and are unreachable through /v1/namespaces: ...

`kosha-server migrate-namespace` (#344) moves bare namespaces to
`<tenant>/<name>`, one at a time or as a batch. It is an offline command (a
Job, or by hand), not an endpoint. It needs `DATABASE_URL` and the same S3
settings as the server (`KOSHA_S3_BUCKET`, `KOSHA_S3_PREFIX`, ...), so
`kosha-config` and `kosha-secret` are all it needs. Without
`KOSHA_S3_BUCKET` it moves segments inside `KOSHA_DATA_DIR`.

    kosha-server migrate-namespace --list-unreachable
    kosha-server migrate-namespace --from <bare> --to <tenant>/<name> [--dry-run] [--keep-source]
    kosha-server migrate-namespace --map <file> [--dry-run] [--keep-source]
    kosha-server migrate-namespace --all-unreachable --tenant <tenant> [--dry-run] [--keep-source]
    kosha-server migrate-namespace --verify (--map <file> | --from <bare> --to <tenant>/<name> | --all-unreachable)

A map file holds one `bare=tenant/name` per line (`#` starts a comment), or
JSON: `{"bare": "tenant/name", ...}` or
`[{"from": "bare", "to": "tenant/name"}, ...]`. A bare id or destination
listed twice is rejected before anything runs. `--all-unreachable --tenant
<t>` maps every bare id `b` to `<t>/<b>`, for a deployment with one tenant.

A batch runs the steps below for each namespace in order. When it refuses
one (a live writer, a WAL tail, a collision, a branch) it prints the
reason and moves on to the next. It ends with a summary table, one row per
namespace (`moved`, `would move`, `skipped`, `refused`, with documents,
objects and the reason), and exits non-zero if it refused any. `--dry-run`
covers the whole batch. A rerun skips the namespaces already moved, so fix
whatever it refused and run the same batch again.

`--verify` re-checks a finished migration and changes nothing. For each
pair it checks that the bare id is gone from the control plane, the
destination exists, and every segment the destination's manifest lists has
objects under `<tenant>/<name>/`. It prints one row per namespace (`ok` or
`FAILED`, documents, segments), notes source objects a `--keep-source` run
left behind, and lists any bare namespace that is still unreachable. It
exits non-zero if a row failed or a bare namespace is left. After an
`--all-unreachable` run, `--verify --all-unreachable` can only check that
no bare id is left. Use a map file to get the per-namespace checks.

What a run does for each namespace, in order:

1. Takes the writer lease (#254) on both ids. A live writer holding either
   lease makes it refuse: stop the writer first.
2. Refuses when the WAL holds records for the bare id past the manifest's
   checkpoint. With `KOSHA_WAL_MODE=s3` it reads every stream under `_wal/`
   in the bucket. With a local WAL it reads `KOSHA_DATA_DIR/_wal`, which
   lives on the ingest pod's disk; when that is not mounted, let the
   writer's idle flush run, stop the writer and pass `--skip-wal-check`
   (but see step 5: prefer mounting the WAL).
3. Copies every object of the manifest's segments (data files, footers,
   deletion bitmaps, `_COMMIT` markers last) from `<bare>/` to
   `<tenant>/<name>/` with server-side `CopyObject`. Objects already copied at
   the same size are skipped. Objects under `<bare>/` that belong to no
   segment of the manifest are left alone: if a tenant is named like the
   bare namespace, its namespaces share the prefix.
4. Checks that every copied object is at the destination with the same
   size, and that counts and bytes match.
5. Marks the bare id discarded in every WAL stream it checked, through its
   highest LSN there (the `discarded` WAL meta entry a namespace DELETE
   writes). Without the bare id's manifest, a writer's recovery would
   otherwise replay its already-flushed records still sitting in group
   files and republish a stale bare namespace. `--skip-wal-check` cannot
   do this: a WAL group file still holding records of the bare id replays
   them on the writer's next boot.
6. Re-keys the control plane in one Postgres transaction:
   `kosha.namespaces`, `kosha.manifests`, `kosha.writer_leases` (the token
   is carried over; the old id's lease is bumped and expired) and
   `kosha.retired_namespaces` (the bare id is retired at its last version).
   It fails, and changes nothing, when `<tenant>/<name>` already exists or
   the manifest moved since step 2.
7. Reopens the manifest under `<tenant>/<name>` and checks the segment list
   and document count.
8. Deletes the copied objects under `<bare>/` (not with `--keep-source`).

A rerun is safe at any point. Before step 6 it starts over and skips what
is already copied; after step 6 it finds the new id in the control plane
and only deletes source objects (so `--keep-source` now, plain rerun
later, deletes the source when you are ready). From then on the new id
is authoritative, so a rerun never copies: it deletes each source object
whose destination object exists, and leaves the others alone.

It refuses a sharded namespace and a namespace whose segments a branch of
another namespace reads (#208); move or delete those by hand.

### Staging / prod procedure

Do this for each environment before it takes a build past #262, or right
after (the data is invisible, not lost, until it is moved).

#### Via GitHub Actions (recommended for EKS)

Use the **Migrate Pre-#262 Namespaces** workflow
(`.github/workflows/migrate-namespaces.yml`) from the Actions tab or via
`gh workflow run migrate-namespaces.yml`:

1. `mode=list-unreachable` — read-only; prints unreachable bare namespaces
   in the step summary.
2. `mode=dry-run` with either `tenant=<tenant>` (maps every bare id `b` to
   `<tenant>/<b>`) or `namespace_map=bare1=tenant/name1,bare2=tenant/name2`
   (or JSON). With `manage_writer=true` (default), the workflow stops
   `deploy/kosha`, runs the Job, and always restores `deploy/kosha`
   afterward. Set `skip_wal_check=true` if the cluster uses a local WAL.
3. `mode=run` with the same `tenant` / `namespace_map` (defaults to
   `keep_source=true`). On success it restores `deploy/kosha` and restarts
   `deploy/kosha-query`.
4. `mode=verify` (pass the same `namespace_map` for per-namespace checks,
   or leave both blank to verify no unreachable bare namespaces remain).
5. Once verified, rerun `mode=run` with `keep_source=false` to delete the
   old S3 source objects.

#### Manual `kubectl` procedure

1. List what needs moving and pick the tenant for each namespace (the
   tenant of the API key its clients use; `default` for `KOSHA_API_KEY`).
   Write one `bare=tenant/name` line per namespace into the
   `namespaces.map` key of the ConfigMap in
   `k8s/base/job-migrate-namespace.yaml`, and set that file's image to the
   tag the cluster runs:

       kubectl -n kosha exec deploy/kosha -- kosha-server migrate-namespace --list-unreachable

2. Let the writer flush, then stop it, so nothing writes the bare ids while
   they move. No client can write a bare id since #262, and the idle flush
   (`KOSHA_FLUSH_MAX_AGE_MS`, default 1 s; check it is not `0`) publishes
   whatever the writer still buffers or recovered from its WAL, bare
   namespaces included. Give it a few seconds after boot, then:

       kubectl -n kosha scale deploy/kosha --replicas=0

   Query pods can keep serving other namespaces.

3. Dry run the whole batch. The Job ships with `MODE: dry-run`. With a
   local WAL (no `KOSHA_WAL_MODE=s3`) the Job cannot read the ingest pod's
   WAL, so set `EXTRA_ARGS` to `--skip-wal-check`, but only after step 2:

       kubectl apply -f k8s/base/job-migrate-namespace.yaml
       kubectl -n kosha logs -f job/kosha-migrate-namespace

   Check each namespace's plan (objects, bytes, documents) and the summary
   table. Every row should read `would move`. Fix anything `refused`
   before going on.

4. Real run: set `MODE` to `run` and run the Job again. Add
   `--keep-source` to `EXTRA_ARGS` for prod's first run if you want the old
   objects kept until clients have checked the data:

       kubectl -n kosha delete job kosha-migrate-namespace
       kubectl apply -f k8s/base/job-migrate-namespace.yaml
       kubectl -n kosha logs -f job/kosha-migrate-namespace

   The Job fails if it refused any namespace. The log says why for each
   one. Fix the cause and repeat this step: the namespaces already moved
   show as `skipped`.

5. Start the writer and restart the query pods, so every pod drops its
   view of the bare ids:

       kubectl -n kosha scale deploy/kosha --replicas=1
       kubectl -n kosha rollout restart deploy/kosha-query

6. Verify. Set `MODE` to `verify` and run the Job once more. It must end
   with `verify: OK` and `unreachable bare namespaces: none`, and every
   row's `DOCS` must equal what step 4 printed for that namespace:

       kubectl -n kosha delete job kosha-migrate-namespace
       kubectl apply -f k8s/base/job-migrate-namespace.yaml
       kubectl -n kosha logs -f job/kosha-migrate-namespace

   Spot-check a namespace as its tenant too:

       curl -H "Authorization: Bearer <tenant key>" "$KOSHA/v1/namespaces/<name>/stats"

   The boot warning no longer lists any namespace. After a `--keep-source`
   run, the verify rows note the source objects left behind: rerun step 4
   without `--keep-source` when you are ready to delete them. Local disk
   caches still hold the old copies under `<bare>/`. They are only a cache
   and can be deleted.

To move a single namespace by hand instead, run the same command from a
one-off pod with the server's configuration:

    kubectl -n kosha run kosha-migrate-ns --rm -it --restart=Never \
      --image=<registry>/decover/kosha:<tag> \
      --overrides='{"spec":{"serviceAccountName":"kosha","containers":[{"name":"kosha-migrate-ns","image":"<registry>/decover/kosha:<tag>","args":["migrate-namespace","--from","<bare>","--to","<tenant>/<name>","--dry-run"],"envFrom":[{"configMapRef":{"name":"kosha-config"}},{"secretRef":{"name":"kosha-secret"}}]}]}}'

## Local verification

    kustomize build k8s/stage
    kustomize build k8s/saas
    kubectl apply --dry-run=client -k k8s/stage
    # with real cluster credentials:
    kubectl apply --dry-run=server -k k8s/stage
