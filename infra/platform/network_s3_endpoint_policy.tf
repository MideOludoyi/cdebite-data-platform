locals {
  s3_endpoint_read_buckets = [
    "cde-capstone-project",
    "prod-eu-central-1-starport-layer-bucket",
    "al2023-repos-eu-central-1-de612dc2",
    "amazon-ssm-eu-central-1",
    "aws-ssm-eu-central-1"
  ]
}

resource "aws_vpc_endpoint_policy" "s3" {
  vpc_endpoint_id = aws_vpc_endpoint.s3.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "UseProjectLake"
        Effect    = "Allow"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [aws_s3_bucket.data_lake.arn, "${aws_s3_bucket.data_lake.arn}/*"]
      },
      {
        Sid       = "ReadSourceAndSoftwareBuckets"
        Effect    = "Allow"
        Principal = "*"
        Action    = ["s3:Get*", "s3:List*"]
        Resource = flatten([
          for bucket in local.s3_endpoint_read_buckets :
          ["arn:aws:s3:::${bucket}", "arn:aws:s3:::${bucket}/*"]
        ])
      }
    ]
  })
}
