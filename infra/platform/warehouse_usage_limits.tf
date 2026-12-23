resource "aws_redshiftserverless_usage_limit" "warehouse_alert" {
  resource_arn  = aws_redshiftserverless_workgroup.warehouse.arn
  usage_type    = "serverless-compute"
  period        = "daily"
  amount        = 4
  breach_action = "emit-metric"
}

resource "aws_redshiftserverless_usage_limit" "warehouse_stop" {
  resource_arn  = aws_redshiftserverless_workgroup.warehouse.arn
  usage_type    = "serverless-compute"
  period        = "daily"
  amount        = 8
  breach_action = "deactivate"
}
