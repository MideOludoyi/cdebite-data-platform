resource "aws_security_group" "warehouse" {
  name_prefix = "cdebite-warehouse-"
  description = "CDEBite Redshift Serverless reachable only from the runner"
  vpc_id      = aws_vpc.platform.id

  tags = {
    Name      = "cdebite-warehouse"
    Project   = "CDEBite"
    Purpose   = "redshift-serverless"
    ManagedBy = "Terraform"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_vpc_security_group_ingress_rule" "warehouse_from_runner" {
  security_group_id            = aws_security_group.warehouse.id
  description                  = "Redshift connections from the Airflow runner"
  ip_protocol                  = "tcp"
  from_port                    = 5439
  to_port                      = 5439
  referenced_security_group_id = aws_security_group.runner.id
}

resource "aws_vpc_security_group_egress_rule" "runner_redshift" {
  security_group_id            = aws_security_group.runner.id
  description                  = "Redshift connections to the warehouse"
  ip_protocol                  = "tcp"
  from_port                    = 5439
  to_port                      = 5439
  referenced_security_group_id = aws_security_group.warehouse.id
}

resource "aws_vpc_security_group_egress_rule" "warehouse_s3" {
  security_group_id = aws_security_group.warehouse.id
  description       = "S3 through the gateway endpoint for COPY with Enhanced VPC Routing"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
}
