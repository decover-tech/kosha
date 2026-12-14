# Private Networking Runbook (AWS PrivateLink & Private-Only Orgs)

Kosha supports private connectivity over **AWS PrivateLink** (and GCP Private
Service Connect) together with per-organization **private-only** enforcement
(`403 private_network_required`, issue #807).

## Architecture

- **Public ingress (`:8080`)**: serves public API traffic, kubelet probes
  (`/v1/healthz`, `/v1/readyz`), and Prometheus `/metrics` without PROXY
  protocol.
- **PrivateLink listener (`:8443`, `KOSHA_PRIVATE_LISTEN_ADDR`)**: dedicated
  TCP/TLS listener that **requires PROXY protocol v2** on every connection.
  Connections missing the v2 binary signature or carrying truncated/malformed
  headers are dropped immediately before TLS/HTTP parsing.
- **AWS VPCE ID verification**: the server parses the PROXY protocol v2 AWS
  TLV (`0xEA`, subtype `0x01`) to extract the consumer VPC endpoint ID
  (`vpce-...`). Server-owned pseudo-headers are stripped from every external
  request so callers cannot spoof a VPC endpoint ID.
- **Org network policy (`kosha.org_network_policies`)**: each organization may
  set `{"private_only": true, "allowed_vpce_ids": ["vpce-..."]}` via the admin
  API. Policy updates are audited in `kosha.audit_log` and take effect across
  all pods within `KOSHA_NETWORK_POLICY_CACHE_SECS` (default 10 s) with no pod
  restart.

---

## Operator Setup (One-Time per SaaS Cell)

### 1. Deploy the PrivateLink overlay

Use `k8s/saas-privatelink` (or include `../components/private-link` in your
cell overlay). Set `service.beta.kubernetes.io/aws-load-balancer-subnets` on
`Service/kosha-private-aws` to the cell's private NLB subnets, and set
`KOSHA_PRIVATE_NETWORK_CIDRS` to those subnet CIDRs.

```sh
kustomize build k8s/saas-privatelink | kubectl apply -f -
kubectl -n kosha-saas get svc kosha-private-aws
```

Verify the provisioned NLB has **PROXY protocol v2 enabled** on its target
group (`service.beta.kubernetes.io/aws-load-balancer-proxy-protocol: "*"`) and
targets pod port `8443` (`private`).

Look up the NLB ARN:

```sh
aws elbv2 describe-load-balancers \
  --query "LoadBalancers[?Scheme=='internal'].[LoadBalancerName,LoadBalancerArn]" \
  --output table
```

### 2. Provision the AWS VPC Endpoint Service

**Option A — Terraform (recommended):**

Apply [`deploy/terraform/privatelink`](../../deploy/terraform/privatelink/README.md)
with the NLB ARN, initial `allowed_principals`, and optional `private_dns_name`:

```hcl
module "kosha_privatelink" {
  source = "./deploy/terraform/privatelink"

  nlb_arn            = "<INTERNAL_NLB_ARN>"
  allowed_principals = ["arn:aws:iam::<CUSTOMER_ACCOUNT_ID>:root"]
  private_dns_name   = "private.api.example.com"
}
```

Record the output `endpoint_service_name` (e.g.
`com.amazonaws.vpce.us-east-1.vpce-svc-0123456789abcdef0`). If
`private_dns_name` is set, create the Route 53 TXT record returned by
`private_dns_name_configuration` and trigger domain verification:

```sh
aws ec2 start-vpc-endpoint-service-private-dns-verification \
  --service-id <vpce-svc-...>
```

**Option B — AWS CLI:**

```sh
aws ec2 create-vpc-endpoint-service-configuration \
  --network-load-balancer-arns <INTERNAL_NLB_ARN> \
  --acceptance-required \
  --private-dns-name private.api.example.com

aws ec2 modify-vpc-endpoint-service-permissions \
  --service-id <vpce-svc-...> \
  --add-allowed-principals "arn:aws:iam::<CUSTOMER_ACCOUNT_ID>:root"
```

---

## Customer Onboarding Runbook

### 1. Allowlist the customer's AWS principal

Add `"arn:aws:iam::<CUSTOMER_ACCOUNT_ID>:root"` (or a scoped IAM role ARN) to
`allowed_principals` in Terraform and apply. Give the customer:

- **Endpoint service name**: `com.amazonaws.vpce.<region>.vpce-svc-...`
- **Private DNS hostname** (if enabled): e.g. `private.api.example.com`
- **Availability zones**: from `availability_zones` output.

### 2. Customer creates the Interface VPC Endpoint

In the customer's AWS account (same region, subnets matching the service AZs):

```sh
aws ec2 create-vpc-endpoint \
  --vpc-id <CUSTOMER_VPC_ID> \
  --vpc-endpoint-type Interface \
  --service-name com.amazonaws.vpce.<region>.vpce-svc-... \
  --subnet-ids <SUBNET_A> <SUBNET_B> \
  --security-group-ids <SG_ALLOWING_TCP_443> \
  --private-dns-enabled
```

The customer shares the resulting endpoint ID (`vpce-...`).

### 3. Accept the VPC endpoint connection

```sh
aws ec2 accept-vpc-endpoint-connections \
  --service-id <vpce-svc-...> \
  --vpc-endpoint-ids <vpce-...>
```

Wait until the endpoint state transitions from `pendingAcceptance` to `available`.

### 4. Configure the organization's network policy in Kosha

Set the allowlisted VPCE ID(s) and enable `private_only`:

```sh
curl -sS -X POST "https://api.example.com/v1/admin/orgs/${ORG_ID}/network-policy" \
  -H "Authorization: Bearer ${KOSHA_ADMIN_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "network_policy": {
      "private_only": true,
      "allowed_vpce_ids": ["vpce-0123456789abcdef0"]
    }
  }'
```

Confirm the policy and audit trail:

```sh
curl -sS "https://api.example.com/v1/admin/orgs/${ORG_ID}/network-policy" \
  -H "Authorization: Bearer ${KOSHA_ADMIN_KEY}"

curl -sS "https://api.example.com/v1/admin/orgs/${ORG_ID}/audit-log?limit=5" \
  -H "Authorization: Bearer ${KOSHA_ADMIN_KEY}"
```

The audit log records `org.network_policy_updated` with the actor, timestamp,
`private_only`, and `allowed_vpce_ids`.

### 5. Verify end-to-end

1. **Public ingress is denied (`403 private_network_required`)**:
   Calling `https://api.example.com/v1/namespaces` with the customer's tenant
   API key returns HTTP `403` with `{"code": "private_network_required", ...}`.
2. **PrivateLink ingress succeeds (`200 OK`)**:
   From inside the customer VPC, resolve the private DNS name (confirming it
   resolves to the customer VPC's private ENI IPs) and run the quickstart /
   `GET /v1/namespaces` with the same API key — it returns HTTP `200`.
3. **Unlisted VPCE is denied (`403 private_network_required`)**:
   A request arriving over a different `vpce-...` not in `allowed_vpce_ids` is
   rejected with HTTP `403 private_network_required`.

---

## Rotating or Offboarding an Endpoint

- **Zero-downtime rotation**: add the new `vpce-...` to `allowed_vpce_ids`
  alongside the existing one, verify traffic shifts to the new endpoint, then
  remove the old `vpce-...` from `allowed_vpce_ids` and reject/delete the old
  VPC endpoint connection.
- **Immediate revocation**: remove the `vpce-...` via
  `POST /v1/admin/orgs/{org}/network-policy` (effective across all pods within
  `KOSHA_NETWORK_POLICY_CACHE_SECS`, default 10 s) and run
  `aws ec2 reject-vpc-endpoint-connections`.

## Troubleshooting

| Symptom | Cause / Fix |
| --- | --- |
| Connection reset immediately on `:8443` | Client or NLB did not send a valid PROXY protocol v2 header. Verify `proxy_protocol_v2.enabled=true` on the NLB target group and that direct callers are not hitting `:8443` without PROXY v2. |
| `403 private_network_required` over PrivateLink | Check that the customer's `vpce-...` ID matches `allowed_vpce_ids` exactly (`GET /v1/admin/orgs/{org}/network-policy`) and that `KOSHA_PRIVATE_LISTEN_ADDR` is receiving the NLB traffic with PROXY v2 enabled. |
| `403` on forwarded writes (`POST /documents`, etc.) | On split query/ingest deployments, ensure internal mTLS (`KOSHA_INTERNAL_TLS=required`) or `KOSHA_TRUSTED_PROXIES` includes the query pod CIDR so the ingest pod trusts the query pod's forwarded PrivateLink metadata. |
| Policy update not yet active on peer pod | Policies are cached for `KOSHA_NETWORK_POLICY_CACHE_SECS` (default 10 s); wait one TTL interval. |
