variable "alert_email" {
  description = "Email address that receives CDEBite pipeline and cost alerts."
  type        = string
  nullable    = false
  sensitive   = true

  validation {
    condition     = can(regex("^[^@ ]+@[^@ ]+[.][^@ ]+$", var.alert_email))
    error_message = "The alert email must be a single email address."
  }
}

resource "aws_sns_topic" "alerts" {
  name = "cdebite-pipeline-alerts"

  tags = {
    Project   = "CDEBite"
    Purpose   = "pipeline-alerts"
    ManagedBy = "Terraform"
  }
}

resource "aws_sns_topic_subscription" "alert_email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}
