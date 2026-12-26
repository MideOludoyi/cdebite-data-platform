locals {
  # Lisbon business hours. The stop is a safety net if someone forgets.
  runner_schedules = {
    start = { action = "startInstances", cron = "cron(0 7 * * ? *)" }
    stop  = { action = "stopInstances", cron = "cron(0 22 * * ? *)" }
  }
}

resource "aws_iam_role" "runner_scheduler" {
  count = var.enable_runner ? 1 : 0

  name_prefix = "cdebite-runner-scheduler-"
  description = "EventBridge Scheduler role that starts and stops the CDEBite runner"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = {
        StringEquals = { "aws:SourceAccount" = var.project_account_id }
      }
    }]
  })

  tags = {
    Project   = "CDEBite"
    Purpose   = "runner-schedule"
    ManagedBy = "Terraform"
  }
}

resource "aws_iam_role_policy" "runner_scheduler" {
  count = var.enable_runner ? 1 : 0

  name = "cdebite-runner-start-stop"
  role = aws_iam_role.runner_scheduler[0].name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "StartAndStopRunner"
      Effect   = "Allow"
      Action   = ["ec2:StartInstances", "ec2:StopInstances"]
      Resource = aws_instance.runner[0].arn
    }]
  })
}

resource "aws_scheduler_schedule" "runner" {
  for_each = var.enable_runner ? local.runner_schedules : {}

  name                         = "cdebite-runner-${each.key}"
  description                  = "Daily ${each.key} of the CDEBite runner"
  schedule_expression          = each.value.cron
  schedule_expression_timezone = "Europe/Lisbon"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = "arn:aws:scheduler:::aws-sdk:ec2:${each.value.action}"
    role_arn = aws_iam_role.runner_scheduler[0].arn
    input    = jsonencode({ InstanceIds = [aws_instance.runner[0].id] })
  }
}
