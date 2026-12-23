resource "aws_iam_role_policy" "runner_alerts" {
  name = "cdebite-runner-alerts"
  role = aws_iam_role.runner.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "PublishPipelineAlerts"
      Effect   = "Allow"
      Action   = "sns:Publish"
      Resource = aws_sns_topic.alerts.arn
    }]
  })
}
