# Mock-provider plan harness for CI (`terraform validate` + `terraform plan`
# with mock credentials, no AWS API calls).
terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }
}

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "mock_access_key"
  secret_key                  = "mock_secret_key"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  skip_region_validation      = true
}

module "privatelink" {
  source = "../"

  nlb_arn = "arn:aws:elasticloadbalancing:us-east-1:111122223333:loadbalancer/net/kosha-private-aws/0123456789abcdef"
  allowed_principals = [
    "arn:aws:iam::444455556666:root",
  ]
  private_dns_name = "private.api.example.com"
}
