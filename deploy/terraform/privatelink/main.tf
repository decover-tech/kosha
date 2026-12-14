resource "aws_vpc_endpoint_service" "kosha" {
  acceptance_required        = var.acceptance_required
  network_load_balancer_arns = [var.nlb_arn]
  private_dns_name           = var.private_dns_name
  supported_ip_address_types = var.supported_ip_address_types

  tags = merge(
    {
      Name      = "kosha-privatelink"
      ManagedBy = "terraform"
      Component = "kosha-privatelink"
    },
    var.tags,
  )
}

resource "aws_vpc_endpoint_service_allowed_principal" "consumer" {
  for_each = toset(var.allowed_principals)

  vpc_endpoint_service_id = aws_vpc_endpoint_service.kosha.id
  principal_arn           = each.value
}
