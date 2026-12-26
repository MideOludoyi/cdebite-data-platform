variable "enable_runner" {
  description = "Launch the EC2 runner and its schedules. AWS declined instance launches for this new account in December 2026."
  type        = bool
  default     = false
  nullable    = false
}

# AWS publishes the current Amazon Linux 2023 image ID in this public parameter.
data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

resource "aws_instance" "runner" {
  count = var.enable_runner ? 1 : 0

  ami                  = data.aws_ssm_parameter.al2023.insecure_value
  instance_type        = "t3.large"
  subnet_id            = aws_subnet.runner.id
  iam_instance_profile = aws_iam_instance_profile.runner.name

  vpc_security_group_ids = [aws_security_group.runner.id]

  # Outbound only. The security group allows no inbound traffic, and operators
  # connect through Session Manager. A public address avoids a NAT gateway.
  associate_public_ip_address = true
  user_data                   = file("${path.module}/runner_user_data.sh")

  # Standard credits cap CPU bursts instead of billing for surplus credits.
  credit_specification {
    cpu_credits = "standard"
  }

  # Require session tokens. A hop limit of 2 lets containers reach the role.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = 40
    encrypted             = true
    delete_on_termination = true
  }

  tags = {
    Name      = "cdebite-runner"
    Project   = "CDEBite"
    Purpose   = "airflow-runner"
    ManagedBy = "Terraform"
  }

  lifecycle {
    # A newer image must not replace the running host. Rebuild it deliberately.
    ignore_changes = [ami, user_data]
  }
}

output "runner_instance_id" {
  description = "EC2 instance ID of the CDEBite runner."
  value       = one(aws_instance.runner[*].id)
  sensitive   = true
}
