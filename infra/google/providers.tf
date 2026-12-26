variable "project_id" {
  description = "Globally unique ID for the dedicated CDEBite Google Cloud project."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "Use 6 to 30 lowercase letters, digits or hyphens, starting with a letter."
  }
}

# Creates the project with the operator's Application Default Credentials.
provider "google" {}

# Local credentials need a project to charge API quota to. Calls inside the new
# project use the project itself. Projects created through the API start with no
# services, so the two APIs the provider itself calls are enabled once with gcloud
# after the project exists:
#   gcloud services enable serviceusage.googleapis.com \
#     cloudresourcemanager.googleapis.com --project <project_id>
provider "google" {
  alias                 = "project"
  project               = var.project_id
  billing_project       = var.project_id
  user_project_override = true
}
