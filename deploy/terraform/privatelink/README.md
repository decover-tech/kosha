# AWS PrivateLink VPC Endpoint Service (Terraform)

Provisions the `aws_vpc_endpoint_service` and per-customer
`aws_vpc_endpoint_service_allowed_principal` resources fronting Kosha's internal
NLB (`k8s/components/private-link/service-private-aws.yaml`, issue #807).

## Usage

```hcl
module "kosha_privatelink" {
  source = "./deploy/terraform/privatelink"

  nlb_arn = "arn:aws:elasticloadbalancing:us-east-1:111122223333:loadbalancer/net/kosha-private-aws/0123456789abcdef"
  allowed_principals = [
    "arn:aws:iam::444455556666:root",
  ]
  private_dns_name = "private.api.example.com"
}
```

`allowed_principals` is required and must list at least one valid AWS IAM ARN.
Set `acceptance_required = true` (default) so every customer endpoint request
requires explicit operator acceptance before traffic flows.

## Offline Validation (CI / Local)

```sh
cd deploy/terraform/privatelink/test-plan
terraform init -backend=false
terraform validate
terraform plan -refresh=false
```

See [docs/operations/privatelink.md](../../../docs/operations/privatelink.md) for
the full onboarding runbook and AWS CLI equivalent.
