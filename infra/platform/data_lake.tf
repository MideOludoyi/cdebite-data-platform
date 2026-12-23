resource "aws_s3_bucket" "data_lake" {
  bucket_prefix = "cdebite-lake-"
  force_destroy = false

  tags = {
    Project   = "CDEBite"
    Purpose   = "data-lake"
    ManagedBy = "Terraform"
  }
}

output "data_lake_bucket_name" {
  description = "S3 bucket name for the CDEBite data lake."
  value       = aws_s3_bucket.data_lake.id
}
