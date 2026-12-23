variable "project_account_id" {
  description = "AWS account ID approved for the CDEBite infrastructure."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[0-9]{12}$", var.project_account_id))
    error_message = "The project account ID must contain exactly 12 digits."
  }
}

provider "aws" {
  region              = "eu-central-1"
  allowed_account_ids = [var.project_account_id]
}
