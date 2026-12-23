resource "aws_route_table" "warehouse" {
  vpc_id = aws_vpc.platform.id

  tags = {
    Name      = "cdebite-warehouse-private"
    Project   = "CDEBite"
    Purpose   = "redshift-serverless"
    ManagedBy = "Terraform"
  }
}

resource "aws_route_table_association" "warehouse" {
  for_each = aws_subnet.warehouse

  subnet_id      = each.value.id
  route_table_id = aws_route_table.warehouse.id
}
