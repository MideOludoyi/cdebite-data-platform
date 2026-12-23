resource "aws_s3_bucket" "terraform_state" {
  bucket_prefix = "cdebite-tfstate-"
  force_destroy = false

  lifecycle {
    prevent_destroy = true
  }

  tags = {
    Project   = "CDEBite"
    Purpose   = "terraform-state"
    ManagedBy = "Terraform"
  }
}

output "state_bucket_name" {
  description = "S3 bucket name for the Terraform backend."
  value       = aws_s3_bucket.terraform_state.id
}
