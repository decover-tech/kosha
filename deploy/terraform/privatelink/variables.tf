variable "nlb_arn" {
  description = "ARN of the internal Network Load Balancer created by k8s/components/private-link/service-private-aws.yaml."
  type        = string

  validation {
    condition     = can(regex("^arn:aws(-[a-z]+)?:elasticloadbalancing:[a-z0-9-]+:[0-9]{12}:loadbalancer/net/.+$", var.nlb_arn))
    error_message = "nlb_arn must be a valid AWS Network Load Balancer ARN."
  }
}

variable "allowed_principals" {
  description = "AWS IAM principal ARNs permitted to discover and create VPC endpoints against this PrivateLink service (required)."
  type        = list(string)

  validation {
    condition     = length(var.allowed_principals) > 0
    error_message = "allowed_principals must contain at least one AWS IAM principal ARN."
  }

  validation {
    condition = alltrue([
      for arn in var.allowed_principals :
      can(regex("^arn:aws(-[a-z]+)?:iam::[0-9]{12}:(root|role/.+|user/.+)$", arn))
    ])
    error_message = "Every entry in allowed_principals must be a valid AWS IAM root, role, or user ARN."
  }
}

variable "acceptance_required" {
  description = "Require manual operator acceptance of incoming customer VPC endpoint connection requests."
  type        = bool
  default     = true
}

variable "private_dns_name" {
  description = "Optional private DNS hostname advertised to consumers (e.g. private.api.example.com). Requires Route 53 TXT domain verification."
  type        = string
  default     = null
}

variable "supported_ip_address_types" {
  description = "IP address types supported by the VPC endpoint service."
  type        = list(string)
  default     = ["ipv4"]
}

variable "tags" {
  description = "Additional AWS resource tags applied to the VPC endpoint service."
  type        = map(string)
  default     = {}
}
