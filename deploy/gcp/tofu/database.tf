resource "google_sql_database_instance" "motte" {
  project             = var.project_id
  name                = var.name
  region              = var.region
  database_version    = "POSTGRES_17"
  deletion_protection = var.deletion_protection

  settings {
    edition                     = "ENTERPRISE"
    tier                        = var.database_tier
    availability_type           = "ZONAL"
    disk_type                   = "PD_SSD"
    disk_size                   = 10
    disk_autoresize             = true
    deletion_protection_enabled = var.deletion_protection
    retain_backups_on_delete    = var.deletion_protection
    data_api_access             = var.database_admin == null ? "DISALLOW_DATA_API" : "ALLOW_DATA_API"

    database_flags {
      name  = "cloudsql.iam_authentication"
      value = "on"
    }

    location_preference {
      zone = var.zone
    }

    ip_configuration {
      ipv4_enabled    = false
      private_network = google_compute_network.motte.id
      ssl_mode        = "ENCRYPTED_ONLY"
    }

    backup_configuration {
      enabled                        = true
      start_time                     = "01:00"
      point_in_time_recovery_enabled = true
      # Cloud SQL Enterprise keeps no more.
      transaction_log_retention_days = 7

      backup_retention_settings {
        retained_backups = var.database_backup_days
      }
    }
  }

  depends_on = [google_service_networking_connection.database]
}

resource "google_sql_database" "motte" {
  project  = var.project_id
  name     = "motte"
  instance = google_sql_database_instance.motte.name
}

resource "google_sql_user" "admin" {
  count = var.database_admin == null ? 0 : 1

  project        = var.project_id
  name           = trimsuffix(split(":", var.database_admin)[1], ".gserviceaccount.com")
  instance       = google_sql_database_instance.motte.name
  type           = startswith(var.database_admin, "user:") ? "CLOUD_IAM_USER" : "CLOUD_IAM_SERVICE_ACCOUNT"
  database_roles = ["cloudsqlsuperuser"]
}

resource "google_sql_provision_script" "role" {
  count = var.database_admin == null ? 0 : 1

  project     = var.project_id
  instance    = google_sql_database_instance.motte.name
  database    = google_sql_database.motte.name
  description = "role of the server"
  # The provider runs a script only once. A new text makes it run in every apply that can, so also for a new database.
  script = "-- ${plantimestamp()}\n${file("${path.module}/files/database-role.sql")}"

  depends_on = [google_sql_user.admin]
}

ephemeral "random_password" "database" {
  length  = 40
  special = false
}

resource "google_secret_manager_secret" "database" {
  project   = var.project_id
  secret_id = "${var.name}-database-password"

  replication {
    user_managed {
      replicas {
        location = var.region
      }
    }
  }

  depends_on = [google_project_service.api]
}

resource "google_secret_manager_secret_version" "database" {
  secret                 = google_secret_manager_secret.database.id
  secret_data_wo         = ephemeral.random_password.database.result
  secret_data_wo_version = var.database_password_version
}

# The user gets the password that the secret holds. An apply that stops between the two then repeats with the same
# password, and does not make a second one.
ephemeral "google_secret_manager_secret_version" "database" {
  project = var.project_id
  secret  = google_secret_manager_secret.database.secret_id
  version = google_secret_manager_secret_version.database.version
}

resource "google_sql_user" "motte" {
  project             = var.project_id
  name                = "motte"
  instance            = google_sql_database_instance.motte.name
  password_wo         = ephemeral.google_secret_manager_secret_version.database.secret_data
  password_wo_version = var.database_password_version
  deletion_policy     = "ABANDON"
  # Without a role, Cloud SQL makes the user an administrator of the instance.
  database_roles = ["motte_app"]

  depends_on = [google_sql_provision_script.role]
}

resource "google_sql_provision_script" "check" {
  count = var.database_admin == null ? 0 : 1

  project     = var.project_id
  instance    = google_sql_database_instance.motte.name
  database    = google_sql_database.motte.name
  description = "rights of the server"
  script      = "-- ${plantimestamp()}\n${file("${path.module}/files/database-check.sql")}"

  depends_on = [google_sql_user.motte]
}

resource "terraform_data" "database_admin_run" {
  # replace_triggered_by fails on a resource without instances, so "none" is always there.
  for_each = toset(var.database_admin == null ? ["none"] : ["none", "run"])

  triggers_replace = each.key == "run" ? plantimestamp() : null
}

# The state keeps here that the last check passed for this instance, database and user. An apply with database_admin
# deletes the record first and writes it after the check. With null, a new instance, database or user needs a new record,
# and null cannot write one. No resource may depend on this one: a dependent that is created before it is destroyed makes
# this one keep the old record when the check fails.
resource "terraform_data" "database_checked" {
  input = var.database_admin != null
  # The instance and the user also change in place, for example with a new password, so only a new one counts.
  triggers_replace = [
    google_sql_database_instance.motte.id,
    # An instance that somebody made again by hand has the same id and another account.
    google_sql_database_instance.motte.service_account_email_address,
    google_sql_user.motte.id,
  ]

  lifecycle {
    ignore_changes       = [input]
    replace_triggered_by = [terraform_data.database_admin_run, google_sql_database.motte]

    postcondition {
      condition     = self.input
      error_message = "database_admin = null works only when the last apply with database_admin checked this database and its server user. Set database_admin to the account that runs the apply."
    }
  }

  depends_on = [google_sql_provision_script.check]
}
