variable "operator_principal_arn" {
  description = "IAM role or user ARN allowed to assume the runner role for local Airflow runs. Null allows only EC2."
  type        = string
  default     = null

  validation {
    condition     = var.operator_principal_arn == null || can(regex("^arn:aws:iam::[0-9]{12}:(role|user)/.+$", var.operator_principal_arn))
    error_message = "The operator principal must be one IAM role or user ARN."
  }
}

locals {
  runner_trust = concat(
    [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }],
    # Matching the principal ARN keeps working if an SSO permission set is reprovisioned.
    var.operator_principal_arn == null ? [] : [{
      Sid       = "OperatorRunsPipelineLocally"
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::${var.project_account_id}:root" }
      Action    = "sts:AssumeRole"
      Condition = {
        ArnEquals = { "aws:PrincipalArn" = var.operator_principal_arn }
      }
    }]
  )
}

resource "aws_iam_role" "runner" {
  name_prefix = "cdebite-runner-"
  description = "EC2 role for the CDEBite Airflow runner"

  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = local.runner_trust
  })

  tags = {
    Project   = "CDEBite"
    Purpose   = "airflow-runner"
    ManagedBy = "Terraform"
  }
}
