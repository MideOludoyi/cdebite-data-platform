locals {
  # GitHub issues immutable subjects for this repository. The owner and repository
  # IDs follow the names, so a deleted and recreated repository cannot reuse this trust.
  github_subject = "repo:MideOludoyi@42945580/cdebite-data-platform@1512651751"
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
          "token.actions.githubusercontent.com:sub" = "${local.github_subject}:ref:refs/heads/main"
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
