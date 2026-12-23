locals {
  runner_read_prefixes = ["raw/*", "load/*", "manifests/*"]
  runner_read_arns = [
    for path in local.runner_read_prefixes : "${aws_s3_bucket.data_lake.arn}/${path}"
  ]
}

resource "aws_iam_role_policy" "runner_lake" {
  name = "cdebite-runner-lake"
  role = aws_iam_role.runner.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListBatchFiles"
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = aws_s3_bucket.data_lake.arn
        Condition = {
          StringLike = { "s3:prefix" = local.runner_read_prefixes }
        }
      },
      {
        Sid      = "ReadBatchFiles"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = local.runner_read_arns
      },
      {
        Sid      = "CreateBatchFiles"
        Effect   = "Allow"
        Action   = "s3:PutObject"
        Resource = concat(local.runner_read_arns, ["${aws_s3_bucket.data_lake.arn}/rejected/*"])
        Condition = {
          StringEquals = { "s3:if-none-match" = "*" }
        }
      }
    ]
  })
}
