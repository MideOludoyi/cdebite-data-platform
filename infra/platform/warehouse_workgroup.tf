resource "aws_redshiftserverless_workgroup" "warehouse" {
  workgroup_name       = "cdebite"
  namespace_name       = aws_redshiftserverless_namespace.warehouse.namespace_name
  base_capacity        = 4
  port                 = 5439
  publicly_accessible  = local.warehouse_public
  enhanced_vpc_routing = true
  subnet_ids           = [for subnet in aws_subnet.warehouse : subnet.id]
  security_group_ids   = [aws_security_group.warehouse.id]

  # Add the internet route before going public and remove it after going private.
  depends_on = [aws_route.warehouse_internet]

  tags = {
    Project   = "CDEBite"
    Purpose   = "warehouse"
    ManagedBy = "Terraform"
  }
}
