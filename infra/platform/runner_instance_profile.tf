resource "aws_iam_instance_profile" "runner" {
  name_prefix = "cdebite-runner-profile-"
  role        = aws_iam_role.runner.name

  tags = {
    Project   = "CDEBite"
    Purpose   = "airflow-runner"
    ManagedBy = "Terraform"
  }
}
