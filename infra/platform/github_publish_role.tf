locals {
  github_repository = "MideOludoyi/cdebite-data-platform"
}

resource "aws_iam_role" "github_publish" {
  name_prefix = "cdebite-github-publish-"
  description = "Allow GitHub Actions on main to publish the CDEBite pipeline image"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = aws_iam_openid_connect_provider.github.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = "repo:${local.github_repository}:ref:refs/heads/main"
        }
      }
    }]
  })

  tags = {
    Project   = "CDEBite"
    Purpose   = "github-image-publish"
    ManagedBy = "Terraform"
  }
}
