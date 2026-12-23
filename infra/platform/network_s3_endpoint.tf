resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.platform.id
  service_name      = "com.amazonaws.eu-central-1.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids = [
    aws_route_table.runner.id,
    aws_route_table.warehouse.id
  ]

  tags = {
    Name      = "cdebite-s3"
    Project   = "CDEBite"
    Purpose   = "platform-network"
    ManagedBy = "Terraform"
  }
}
