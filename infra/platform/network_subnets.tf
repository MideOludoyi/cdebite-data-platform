locals {
  warehouse_subnets = {
    "eu-central-1a" = "10.20.10.0/24"
    "eu-central-1b" = "10.20.11.0/24"
    "eu-central-1c" = "10.20.12.0/24"
  }
}

resource "aws_subnet" "runner" {
  vpc_id            = aws_vpc.platform.id
  cidr_block        = "10.20.0.0/24"
  availability_zone = "eu-central-1a"

  tags = {
    Name      = "cdebite-runner-public"
    Project   = "CDEBite"
    Purpose   = "airflow-runner"
    ManagedBy = "Terraform"
  }
}

resource "aws_subnet" "warehouse" {
  for_each = local.warehouse_subnets

  vpc_id            = aws_vpc.platform.id
  cidr_block        = each.value
  availability_zone = each.key

  tags = {
    Name      = "cdebite-warehouse-${each.key}"
    Project   = "CDEBite"
    Purpose   = "redshift-serverless"
    ManagedBy = "Terraform"
  }
}
