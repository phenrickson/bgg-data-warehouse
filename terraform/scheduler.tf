# Cloud Scheduler starts the daily chain.
#
# Fetch Thing IDs used to run on a GitHub Actions `schedule:` cron. GitHub runs those
# best-effort: from late Nov 2026 the 06:00 UTC run started 8-20 hours late and on Dec 2
# was dropped outright, and every later stage waits on it. A workflow_dispatch call starts
# a run at once, so these jobs POST one at 06:00 UTC. Everything after Fetch Thing IDs is
# already chained by workflow_run / repository_dispatch.
#
# GitHub doesn't accept Google-signed (OIDC) tokens, so the call carries a fine-grained PAT
# (Actions: read and write, bgg-data-warehouse only), from the GH_DISPATCH_TOKEN repo
# secret via terraform.yml. Cloud Scheduler can't read Secret Manager, so the token sits
# in the job's header and in Terraform state; its scope is starting/cancelling this repo's
# workflows. When it expires the chain stops starting: replace the secret and re-run
# Terraform.

resource "google_project_service" "cloud_scheduler" {
  project            = var.project_id
  service            = "cloudscheduler.googleapis.com"
  disable_on_destroy = false
}

locals {
  fetch_thing_ids_dispatch_url = "https://api.github.com/repos/phenrickson/bgg-data-warehouse/actions/workflows/fetch_thing_ids.yml/dispatches"

  # A dispatched run always gets an explicit lookback (the input's default is 500), so
  # Sunday's wider window needs its own job.
  fetch_thing_ids_schedules = {
    daily  = { schedule = "0 6 * * 1-6", lookback = "500" }
    sunday = { schedule = "0 6 * * 0", lookback = "5000" }
  }
}

resource "google_cloud_scheduler_job" "fetch_thing_ids" {
  for_each = local.fetch_thing_ids_schedules

  name        = "bgg-fetch-thing-ids-${each.key}"
  project     = var.project_id
  region      = var.region
  description = "Starts the Fetch Thing IDs workflow (lookback ${each.value.lookback}), which sets off the daily chain"
  schedule    = each.value.schedule
  time_zone   = "Etc/UTC"

  # GitHub answers 204 at once; a failed call (a GitHub blip) is worth one more try.
  retry_config {
    retry_count          = 1
    min_backoff_duration = "60s"
  }

  http_target {
    http_method = "POST"
    uri         = local.fetch_thing_ids_dispatch_url
    headers = {
      "Authorization"        = "Bearer ${var.github_dispatch_token}"
      "Accept"               = "application/vnd.github+json"
      "Content-Type"         = "application/json"
      "X-GitHub-Api-Version" = "2022-11-28"
    }
    body = base64encode(jsonencode({
      ref    = "main"
      inputs = { lookback = each.value.lookback }
    }))
  }

  depends_on = [google_project_service.cloud_scheduler]
}
