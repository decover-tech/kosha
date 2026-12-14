output "endpoint_service_id" {
  description = "ID of the AWS VPC endpoint service (vpce-svc-...)."
  value       = aws_vpc_endpoint_service.kosha.id
}

output "endpoint_service_name" {
  description = "Service name customers pass to CreateVpcEndpoint (com.amazonaws.vpce.<region>.vpce-svc-...)."
  value       = aws_vpc_endpoint_service.kosha.service_name
}

output "private_dns_name_configuration" {
  description = "TXT record details for verifying private_dns_name ownership."
  value       = aws_vpc_endpoint_service.kosha.private_dns_name_configuration
}

output "availability_zones" {
  description = "Availability zones in which the VPC endpoint service is available."
  value       = aws_vpc_endpoint_service.kosha.availability_zones
}
