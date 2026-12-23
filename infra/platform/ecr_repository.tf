resource "aws_ecr_repository" "pipeline" {
  name                 = "cdebite-pipeline"
  image_tag_mutability = "IMMUTABLE"
  force_delete         = false

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }

  tags = {
    Project   = "CDEBite"
    Purpose   = "pipeline-image"
    ManagedBy = "Terraform"
  }
}

output "pipeline_repository_url" {
  description = "ECR repository URL for the CDEBite pipeline image."
  value       = aws_ecr_repository.pipeline.repository_url
  sensitive   = true
}
