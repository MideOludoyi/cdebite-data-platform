resource "aws_redshiftserverless_namespace" "warehouse" {
  namespace_name        = "cdebite"
  db_name               = "cdebite"
  admin_username        = "cdebite_admin"
  manage_admin_password = true
  iam_roles             = [aws_iam_role.redshift_copy.arn]
  default_iam_role_arn  = aws_iam_role.redshift_copy.arn

  tags = {
    Project   = "CDEBite"
    Purpose   = "warehouse"
    ManagedBy = "Terraform"
  }
}
