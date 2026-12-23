resource "aws_iam_role" "redshift_copy" {
  name_prefix = "cdebite-redshift-copy-"
  description = "Allow Redshift Serverless to assume the CDEBite COPY role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = [
          "redshift-serverless.amazonaws.com",
          "redshift.amazonaws.com"
        ]
      }
      Action = "sts:AssumeRole"
      Condition = {
        StringEquals = {
          "aws:SourceAccount" = var.project_account_id
        }
      }
    }]
  })

  tags = {
    Project   = "CDEBite"
    Purpose   = "redshift-copy"
    ManagedBy = "Terraform"
  }
}
