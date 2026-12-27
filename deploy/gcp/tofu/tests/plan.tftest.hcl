# Terraform cannot mock a provider with ephemeral resources. A first plan with the real providers calls no API.
provider "google" {
  access_token = "example"
}

variables {
  project_id     = "example-project"
  hostname       = "motte.example.com"
  database_admin = "serviceAccount:apply@example-project.iam.gserviceaccount.com"
  bucket_name    = "example-motte"
  motte_image    = "ghcr.io/majorcontext/motte@sha256:0000000000000000000000000000000000000000000000000000000000000000"
  trusted_keys   = [{ kid = "example", key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", scopes = ["operator", "read"] }]
}

run "without_the_outside_backup" {
  command = plan

  assert {
    condition = length(concat(
      google_storage_bucket.exports, google_storage_bucket_iam_member.exports_write, values(google_storage_bucket_iam_member.backup_read),
      google_service_account.backup, google_service_account.scheduler, google_project_iam_custom_role.export, google_project_iam_member.backup_export,
      google_secret_manager_secret.backup, google_secret_manager_secret_iam_member.backup, google_cloud_run_v2_job.backup,
      google_cloud_run_v2_job_iam_member.scheduler, google_cloud_scheduler_job.backup, google_monitoring_alert_policy.backup,
    )) == 0
    error_message = "Without backup, nothing of the outside backup may exist."
  }

  assert {
    condition     = length(setintersection(keys(google_project_service.api), ["cloudscheduler.googleapis.com", "run.googleapis.com"])) == 0
    error_message = "Without backup, no API of the backup job may be on."
  }

  assert {
    condition     = output.exports_bucket == null && output.backup_job == null && output.backup_key_secret == null
    error_message = "Without backup, its outputs must be null."
  }

  assert {
    condition = [for b in google_sql_database_instance.motte.settings[0].backup_configuration : [
      b.enabled, b.point_in_time_recovery_enabled, b.transaction_log_retention_days, b.backup_retention_settings[0].retained_backups,
    ]] == [[true, true, 7, 7]] && google_storage_bucket.objects.soft_delete_policy[0].retention_duration_seconds == 604800
    error_message = "The database backups, the logs and the soft delete protect the data without the outside backup."
  }
}

run "with_the_outside_backup" {
  command = plan

  variables {
    backup = { endpoint = "https://s3.example.com", bucket = "example-backup" }
  }

  assert {
    condition = alltrue([for r in [
      google_storage_bucket.exports, google_storage_bucket_iam_member.exports_write, google_service_account.backup, google_service_account.scheduler,
      google_project_iam_custom_role.export, google_project_iam_member.backup_export, google_secret_manager_secret.backup,
      google_secret_manager_secret_iam_member.backup, google_cloud_run_v2_job.backup, google_cloud_run_v2_job_iam_member.scheduler,
      google_cloud_scheduler_job.backup, google_monitoring_alert_policy.backup,
    ] : length(r) == 1]) && length(google_storage_bucket_iam_member.backup_read) == 2
    error_message = "With backup, every part of the outside backup must exist."
  }

  assert {
    condition     = length(setintersection(keys(google_project_service.api), ["cloudscheduler.googleapis.com", "run.googleapis.com"])) == 2
    error_message = "The backup job needs its APIs."
  }
}

run "keeps_deleted_data_longer" {
  command = plan

  variables {
    database_backup_days    = 30
    object_soft_delete_days = 31
  }

  assert {
    condition     = google_sql_database_instance.motte.settings[0].backup_configuration[0].backup_retention_settings[0].retained_backups == 30
    error_message = "database_backup_days must set the number of daily backups."
  }

  assert {
    condition     = google_storage_bucket.objects.soft_delete_policy[0].retention_duration_seconds == 31 * 86400
    error_message = "object_soft_delete_days must set the soft delete."
  }
}

run "refuses_objects_that_go_before_the_database_backup" {
  command = plan

  variables {
    database_backup_days = 30
  }

  expect_failures = [var.object_soft_delete_days]
}

run "refuses_a_soft_delete_that_google_does_not_have" {
  command = plan

  variables {
    object_soft_delete_days = 91
  }

  expect_failures = [var.object_soft_delete_days]
}
