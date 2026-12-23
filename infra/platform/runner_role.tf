resource "aws_iam_role" "runner" {
  name_prefix = "cdebite-runner-"
  description = "EC2 role for the CDEBite Airflow runner"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })

  tags = {
    Project   = "CDEBite"
    Purpose   = "airflow-runner"
    ManagedBy = "Terraform"
  }
}
