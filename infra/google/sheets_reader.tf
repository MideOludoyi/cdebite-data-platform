resource "google_project" "cdebite" {
  name       = "CDEBite"
  project_id = var.project_id
  # A course project. Destroying the configuration deletes it.
  deletion_policy = "DELETE"

  labels = {
    project    = "cdebite"
    managed-by = "terraform"
  }
}

resource "google_project_service" "apis" {
  provider = google.project
  for_each = toset(["iam.googleapis.com", "sheets.googleapis.com"])

  project            = google_project.cdebite.project_id
  service            = each.key
  disable_on_destroy = false
}

# The pipeline's identity for reading the four private trackers. Each workbook
# is shared with it as Viewer in Drive; it holds no project roles.
resource "google_service_account" "sheets_reader" {
  provider = google.project

  project      = google_project.cdebite.project_id
  account_id   = "cdebite-sheets-reader"
  display_name = "CDEBite Sheets reader"
  description  = "Reads the four CDEBite trackers for the pipeline"

  depends_on = [google_project_service.apis]
}

output "sheets_reader_email" {
  description = "Email to share each tracker with as Viewer."
  value       = google_service_account.sheets_reader.email
  sensitive   = true
}
