resource "aws_internet_gateway" "platform" {
  vpc_id = aws_vpc.platform.id

  tags = {
    Name      = "cdebite-platform"
    Project   = "CDEBite"
    Purpose   = "platform-network"
    ManagedBy = "Terraform"
  }
}

resource "aws_route_table" "runner" {
  vpc_id = aws_vpc.platform.id

  tags = {
    Name      = "cdebite-runner-public"
    Project   = "CDEBite"
    Purpose   = "airflow-runner"
    ManagedBy = "Terraform"
  }
}

resource "aws_route" "runner_internet" {
  route_table_id         = aws_route_table.runner.id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.platform.id
}

resource "aws_route_table_association" "runner" {
  subnet_id      = aws_subnet.runner.id
  route_table_id = aws_route_table.runner.id
}
