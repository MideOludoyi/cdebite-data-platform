variable "operator_cidr" {
  description = "Public IPv4 /32 of the operator's Mac, allowed to reach the warehouse while no runner exists. Null keeps the warehouse private."
  type        = string
  default     = null
  sensitive   = true

  validation {
    condition     = var.operator_cidr == null || can(regex("^([0-9]{1,3}[.]){3}[0-9]{1,3}/32$", var.operator_cidr))
    error_message = "The operator CIDR must be a single IPv4 address ending in /32."
  }
}

locals {
  # Whether an address is set reveals nothing about the address itself.
  warehouse_public = nonsensitive(var.operator_cidr != null)
}

# Redshift attaches its own public address to the endpoint, which needs a route
# to the internet gateway. COPY still reaches S3 through the more specific
# gateway endpoint route.
resource "aws_route" "warehouse_internet" {
  count = local.warehouse_public ? 1 : 0

  route_table_id         = aws_route_table.warehouse.id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.platform.id
}

# EC2 rejects apostrophes in rule descriptions.
resource "aws_vpc_security_group_ingress_rule" "warehouse_from_operator" {
  count = local.warehouse_public ? 1 : 0

  security_group_id = aws_security_group.warehouse.id
  description       = "Redshift connections from the operator Mac while no runner exists"
  ip_protocol       = "tcp"
  from_port         = 5439
  to_port           = 5439
  cidr_ipv4         = var.operator_cidr
}
