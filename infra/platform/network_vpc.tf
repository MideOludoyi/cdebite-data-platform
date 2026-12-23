resource "aws_vpc" "platform" {
  cidr_block           = "10.20.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name      = "cdebite-platform"
    Project   = "CDEBite"
    Purpose   = "platform-network"
    ManagedBy = "Terraform"
  }
}
