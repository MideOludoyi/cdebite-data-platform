locals {
  # Created outside Terraform so the login never enters state. Only its name is used here.
  source_login_parameter_arn = "arn:aws:ssm:eu-central-1:${var.project_account_id}:parameter/cdebite/source/supabase"
}

resource "aws_iam_role_policy" "runner_pipeline" {
  name = "cdebite-runner-pipeline"
  role = aws_iam_role.runner.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "SignInToRegistry"
        Effect   = "Allow"
        Action   = "ecr:GetAuthorizationToken"
        Resource = "*"
      },
      {
        Sid    = "PullPipelineImage"
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability",
          "ecr:GetDownloadUrlForLayer",
          "ecr:BatchGetImage"
        ]
        Resource = aws_ecr_repository.pipeline.arn
      },
      {
        Sid      = "ReadSourceLogin"
        Effect   = "Allow"
        Action   = "ssm:GetParameter"
        Resource = local.source_login_parameter_arn
      },
      {
        Sid      = "ReadWarehouseLogin"
        Effect   = "Allow"
        Action   = "secretsmanager:GetSecretValue"
        Resource = aws_redshiftserverless_namespace.warehouse.admin_password_secret_arn
      },
      {
        Sid    = "RunWarehouseSql"
        Effect = "Allow"
        Action = [
          "redshift-data:ExecuteStatement",
          "redshift-data:BatchExecuteStatement"
        ]
        Resource = aws_redshiftserverless_workgroup.warehouse.arn
      },
      {
        # Statement IDs are not resources, so limit these to the runner's own statements.
        Sid    = "TrackOwnWarehouseSql"
        Effect = "Allow"
        Action = [
          "redshift-data:DescribeStatement",
          "redshift-data:GetStatementResult",
          "redshift-data:CancelStatement"
        ]
        Resource = "*"
        Condition = {
          StringEquals = { "redshift-data:statement-owner-iam-userid" = "$${aws:userid}" }
        }
      }
    ]
  })
}
