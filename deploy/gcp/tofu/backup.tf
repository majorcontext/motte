locals {
  outside    = var.backup == null ? 0 : 1
  backup_job = "${var.name}-backup"
}

resource "google_storage_bucket" "exports" {
  count = local.outside

  project                     = var.project_id
  name                        = "${var.bucket_name}-exports"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = !var.deletion_protection

  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.api]
}

# Cloud SQL writes the export with the service account of the instance.
resource "google_storage_bucket_iam_member" "exports_write" {
  count = local.outside

  bucket = google_storage_bucket.exports[0].name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_sql_database_instance.motte.service_account_email_address}"
}

resource "google_service_account" "backup" {
  count = local.outside

  project      = var.project_id
  account_id   = "${var.name}-backup"
  display_name = "motte backup job"

  depends_on = [google_project_service.api]
}

# The predefined role with cloudsql.instances.export can also change the instance.
resource "google_project_iam_custom_role" "export" {
  count = local.outside

  project     = var.project_id
  role_id     = "${replace(var.name, "-", "_")}_database_export"
  title       = "motte database export"
  permissions = ["cloudsql.instances.export", "cloudsql.instances.get"]

  depends_on = [google_project_service.api]
}

resource "google_project_iam_member" "backup_export" {
  count = local.outside

  project = var.project_id
  role    = google_project_iam_custom_role.export[0].id
  member  = google_service_account.backup[0].member
}

resource "google_storage_bucket_iam_member" "backup_read" {
  for_each = var.backup == null ? {} : {
    objects = google_storage_bucket.objects.name
    exports = google_storage_bucket.exports[0].name
  }

  bucket = each.value
  role   = "roles/storage.objectViewer"
  member = google_service_account.backup[0].member
}

resource "google_secret_manager_secret" "backup" {
  count = local.outside

  project   = var.project_id
  secret_id = "${var.name}-backup-key"

  replication {
    user_managed {
      replicas {
        location = var.region
      }
    }
  }

  depends_on = [google_project_service.api]
}

resource "google_secret_manager_secret_iam_member" "backup" {
  count = local.outside

  project   = var.project_id
  secret_id = google_secret_manager_secret.backup[0].secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.backup[0].member
}

resource "google_cloud_run_v2_job" "backup" {
  count = local.outside

  project             = var.project_id
  name                = local.backup_job
  location            = var.region
  deletion_protection = false

  template {
    task_count = 1

    template {
      service_account = google_service_account.backup[0].email
      max_retries     = 1
      # The server deletes a retired file after MOTTE_COMPACTION_GRACE, 1 hour. A copy that takes longer can lack files
      # that the exported database names.
      timeout = "3000s"

      containers {
        image   = var.backup_image
        command = ["/bin/sh", "-c", file("${path.module}/files/backup.sh")]

        resources {
          limits = {
            cpu    = "1"
            memory = "1Gi"
          }
        }

        dynamic "env" {
          for_each = {
            PROJECT                               = var.project_id
            INSTANCE                              = google_sql_database_instance.motte.name
            DATABASE                              = google_sql_database.motte.name
            OBJECTS                               = google_storage_bucket.objects.name
            EXPORTS                               = google_storage_bucket.exports[0].name
            KEY_SECRET                            = google_secret_manager_secret.backup[0].id
            OUTSIDE                               = "outside:${var.backup.bucket}/${var.backup.prefix}"
            RCLONE_CONFIG_GOOGLE_TYPE             = "google cloud storage"
            RCLONE_CONFIG_GOOGLE_ENV_AUTH         = "true"
            RCLONE_CONFIG_OUTSIDE_TYPE            = "s3"
            RCLONE_CONFIG_OUTSIDE_PROVIDER        = "Other"
            RCLONE_CONFIG_OUTSIDE_ENV_AUTH        = "true"
            RCLONE_CONFIG_OUTSIDE_ENDPOINT        = var.backup.endpoint
            RCLONE_CONFIG_OUTSIDE_REGION          = var.backup.region
            RCLONE_CONFIG_OUTSIDE_NO_CHECK_BUCKET = "true"
          }

          content {
            name  = env.key
            value = env.value
          }
        }
      }
    }
  }
}

resource "google_service_account" "scheduler" {
  count = local.outside

  project      = var.project_id
  account_id   = "${var.name}-scheduler"
  display_name = "motte backup schedule"

  depends_on = [google_project_service.api]
}

resource "google_cloud_run_v2_job_iam_member" "scheduler" {
  count = local.outside

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_job.backup[0].name
  role     = "roles/run.invoker"
  member   = google_service_account.scheduler[0].member
}

resource "google_cloud_scheduler_job" "backup" {
  count = local.outside

  project   = var.project_id
  name      = local.backup_job
  region    = var.region
  schedule  = var.backup.schedule
  time_zone = "Etc/UTC"

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/${google_cloud_run_v2_job.backup[0].id}:run"

    oauth_token {
      service_account_email = google_service_account.scheduler[0].email
    }
  }

  depends_on = [google_cloud_run_v2_job_iam_member.scheduler]
}
