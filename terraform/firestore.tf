# Firestore: one record per game, so the read API's /games/{id} is a single read instead
# of BigQuery lookups. The daily sync (src/pipeline/sync_games.py) writes the records;
# BigQuery stays the source and can rebuild every record, so there are no backups.
# See docs/superpowers/plans/2026-12-21-game-data-serving.md.

resource "google_project_service" "firestore" {
  project            = var.project_id
  service            = "firestore.googleapis.com"
  disable_on_destroy = false
}

resource "google_firestore_database" "default" {
  project                 = var.project_id
  name                    = "(default)"
  location_id             = var.region
  type                    = "FIRESTORE_NATIVE"
  delete_protection_state = "DELETE_PROTECTION_ENABLED"
  deletion_policy         = "ABANDON"

  depends_on = [google_project_service.firestore]
}

# Nothing queries inside a record: every read is by document ID. Turning indexing off
# for every field we write saves an index write per field per record. Must exist
# before the first sync.
resource "google_firestore_field" "games_unindexed" {
  for_each = toset(["document", "similar", "embedding_version", "synced_at"])

  project    = var.project_id
  database   = google_firestore_database.default.name
  collection = "games"
  field      = each.value

  index_config {}
}

# The read API runs as the pipeline account. The sync runs as terraform-admin, an
# owner, so it needs no grant.
resource "google_project_iam_member" "bgg_pipeline_datastore_user" {
  project = var.project_id
  role    = "roles/datastore.user"
  member  = "serviceAccount:${google_service_account.bgg_pipeline.email}"
}
