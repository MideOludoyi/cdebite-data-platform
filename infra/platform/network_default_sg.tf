resource "aws_default_security_group" "platform" {
  vpc_id = aws_vpc.platform.id

  tags = {
    Name      = "cdebite-default-unused"
    Project   = "CDEBite"
    Purpose   = "platform-network"
    ManagedBy = "Terraform"
  }
}
