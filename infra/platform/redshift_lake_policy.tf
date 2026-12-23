locals {
  redshift_read_prefixes = ["load/*", "manifests/redshift/*"]
}

resource "aws_iam_role_policy" "redshift_lake" {
  name = "cdebite-redshift-lake-read"
  role = aws_iam_role.redshift_copy.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListCopyInputs"
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = aws_s3_bucket.data_lake.arn
        Condition = {
          StringLike = { "s3:prefix" = local.redshift_read_prefixes }
        }
      },
      {
        Sid    = "ReadCopyInputs"
        Effect = "Allow"
        Action = "s3:GetObject"
        Resource = [
          for path in local.redshift_read_prefixes : "${aws_s3_bucket.data_lake.arn}/${path}"
        ]
      }
    ]
  })
}
