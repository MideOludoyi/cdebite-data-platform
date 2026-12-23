resource "aws_security_group" "runner" {
  name_prefix = "cdebite-runner-"
  description = "CDEBite Airflow runner with no inbound access"
  vpc_id      = aws_vpc.platform.id

  tags = {
    Name      = "cdebite-runner"
    Project   = "CDEBite"
    Purpose   = "airflow-runner"
    ManagedBy = "Terraform"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_vpc_security_group_egress_rule" "runner_https" {
  security_group_id = aws_security_group.runner.id
  description       = "HTTPS to AWS and Google APIs, image and package registries"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_egress_rule" "runner_postgres" {
  for_each = {
    direct = 5432
    pooler = 6543
  }

  security_group_id = aws_security_group.runner.id
  description       = "Supabase PostgreSQL ${each.key} connections"
  ip_protocol       = "tcp"
  from_port         = each.value
  to_port           = each.value
  cidr_ipv4         = "0.0.0.0/0"
}
