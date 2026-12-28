locals {
  server_environment = merge(var.environment, {
    MOTTE_LISTEN           = ":8080"
    MOTTE_META             = "postgres"
    MOTTE_BUCKET_KIND      = "gcs"
    MOTTE_BUCKET           = google_storage_bucket.objects.name
    MOTTE_TRUSTED_KEYS     = jsonencode(var.trusted_keys)
    MOTTE_AUDIENCE         = local.audience
    MOTTE_MAINTENANCE      = var.maintenance
    MOTTE_COMPACTION_GRACE = "1h"
  })

  start_script = templatefile("${path.module}/files/start.sh.tftpl", {
    image            = var.motte_image
    password_version = google_secret_manager_secret_version.database.name
    database_host    = google_sql_database_instance.motte.private_ip_address
  })

  cloud_config = {
    write_files = [
      {
        path        = "/etc/motte/environment"
        permissions = "0600"
        content     = join("", [for k, v in local.server_environment : "${k}=${v}\n"])
      },
      {
        path        = "/etc/motte/database-ca.pem"
        permissions = "0644"
        content     = join("\n", google_sql_database_instance.motte.server_ca_cert[*].cert)
      },
      {
        path        = "/etc/motte/start.sh"
        permissions = "0644"
        content     = local.start_script
      },
      {
        path        = "/etc/systemd/system/motte.service"
        permissions = "0644"
        content     = file("${path.module}/files/motte.service")
      },
    ]
    runcmd = ["systemctl daemon-reload", "systemctl start --no-block motte.service"]
  }
}

resource "google_service_account" "server" {
  project      = var.project_id
  account_id   = "${var.name}-server"
  display_name = "motte server"

  depends_on = [google_project_service.api]
}

resource "google_storage_bucket_iam_member" "server" {
  bucket = google_storage_bucket.objects.name
  role   = "roles/storage.objectUser"
  member = google_service_account.server.member
}

resource "google_secret_manager_secret_iam_member" "server" {
  project   = var.project_id
  secret_id = google_secret_manager_secret.database.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.server.member
}

resource "google_project_iam_member" "server_logs" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = google_service_account.server.member
}

resource "google_compute_instance_template" "server" {
  project      = var.project_id
  name_prefix  = "${var.name}-"
  region       = var.region
  machine_type = var.machine_type

  disk {
    source_image = "projects/cos-cloud/global/images/family/${var.cos_image_family}"
    disk_type    = "pd-balanced"
    disk_size_gb = var.disk_size_gb
    boot         = true
    auto_delete  = true
  }

  network_interface {
    subnetwork = google_compute_subnetwork.motte.id
  }

  service_account {
    email  = google_service_account.server.email
    scopes = ["cloud-platform"]
  }

  shielded_instance_config {
    enable_secure_boot          = true
    enable_vtpm                 = true
    enable_integrity_monitoring = true
  }

  metadata = {
    user-data              = "#cloud-config\n${jsonencode(local.cloud_config)}\n"
    enable-oslogin         = "TRUE"
    block-project-ssh-keys = "TRUE"
    serial-port-enable     = "FALSE"
    google-logging-enabled = "true"
    motte-rollout          = var.rollout
  }

  lifecycle {
    create_before_destroy = true
  }

  depends_on = [
    google_compute_router_nat.motte,
    google_project_iam_member.server_logs,
    google_secret_manager_secret_iam_member.server,
    google_storage_bucket_iam_member.server,
  ]
}

# With overlap_updates, an update deletes the old VM when this check passes on the new one, so it asks /ready. /ready also fails while the
# database is away, so the check waits 5 minutes before the group replaces a VM. The load balancer has its own check, and sends no new request to
# the old VM once the group deletes it. So this check needs three answers, normally over 60 s, as a margin for the other one to find the new VM first.
resource "google_compute_health_check" "group" {
  project             = var.project_id
  name                = "${var.name}-group"
  check_interval_sec  = 30
  timeout_sec         = 5
  healthy_threshold   = 3
  unhealthy_threshold = 10

  http_health_check {
    port         = 8080
    request_path = "/ready"
  }

  depends_on = [google_project_service.api]
}

resource "google_compute_instance_group_manager" "server" {
  project            = var.project_id
  name               = var.name
  zone               = var.zone
  base_instance_name = var.name
  target_size        = var.server_count

  version {
    instance_template = google_compute_instance_template.server.self_link_unique
  }

  named_port {
    name = "http"
    port = 8080
  }

  auto_healing_policies {
    health_check      = google_compute_health_check.group.id
    initial_delay_sec = 900
  }

  # RECREATE makes the new VM with the name of the old one, so the new server cannot start before the old one is gone.
  update_policy {
    type                  = "PROACTIVE"
    minimal_action        = "REPLACE"
    replacement_method    = var.overlap_updates ? "SUBSTITUTE" : "RECREATE"
    max_surge_fixed       = var.overlap_updates ? 1 : 0
    max_unavailable_fixed = var.overlap_updates ? 0 : 1
  }

  # The template must not wait for the check: each resource that the template depends on is made before the old one is
  # deleted, and a second database "motte" cannot exist beside the first.
  depends_on = [google_sql_provision_script.check]
}
