mock_provider "google" {
  mock_resource "google_service_account" {
    defaults = {
      email  = "example@example-project.iam.gserviceaccount.com"
      member = "serviceAccount:example@example-project.iam.gserviceaccount.com"
    }
  }

  mock_resource "google_compute_network" {
    defaults = {
      id = "projects/example-project/global/networks/motte"
    }
  }

  mock_resource "google_sql_database_instance" {
    defaults = {
      private_ip_address            = "10.20.0.3"
      service_account_email_address = "sql@example.iam.gserviceaccount.com"
      server_ca_cert                = [{ cert = "CERTIFICATE", common_name = "", create_time = "", expiration_time = "", sha1_fingerprint = "" }]
    }
  }

  mock_resource "google_secret_manager_secret_version" {
    defaults = {
      name    = "projects/1/secrets/motte-database-password/versions/1"
      version = "1"
    }
  }

  mock_resource "google_certificate_manager_dns_authorization" {
    defaults = {
      dns_resource_record = [{ name = "_acme-challenge.motte.example.com.", type = "CNAME", data = "1.authorize.example.com." }]
    }
  }
}

mock_provider "random" {}

variables {
  project_id     = "example-project"
  hostname       = "motte.example.com"
  database_admin = "serviceAccount:apply@example-project.iam.gserviceaccount.com"
  bucket_name    = "example-motte"
  motte_image    = "ghcr.io/majorcontext/motte@sha256:0000000000000000000000000000000000000000000000000000000000000000"
  trusted_keys   = [{ kid = "example", key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", scopes = ["operator", "read"] }]
  backup         = { endpoint = "https://s3.example.com", bucket = "example-backup" }
}

run "refuses_a_first_apply_without_an_admin" {
  command = plan

  variables {
    database_admin = null
  }

  expect_failures = [terraform_data.database_checked]
}

run "defaults" {
  command = apply

  assert {
    condition = [for r in sort([for r in google_compute_security_policy.edge.rule : format("%010d %s", r.priority, r.action)]) : r] == [
      "0000000100 deny(404)", "0000002000 throttle", "2147483647 deny(403)",
    ]
    error_message = "The edge must deny other paths first, then limit, then deny the rest."
  }

  assert {
    condition     = google_compute_url_map.motte.default_service == google_compute_backend_service.motte.id && length(google_compute_url_map.motte.host_rule) == 0 && length(google_compute_url_map.motte.path_matcher) == 0
    error_message = "Without another backend, every path must go to motte."
  }

  assert {
    condition     = google_compute_backend_service.motte.log_config[0].sample_rate == 1
    error_message = "A lower sample rate loses denied requests."
  }

  assert {
    condition     = google_sql_database_instance.motte.settings[0].ip_configuration[0].ipv4_enabled == false && google_sql_database_instance.motte.deletion_protection
    error_message = "The database must have no public address and must be protected."
  }

  assert {
    condition     = google_sql_user.motte.database_roles == tolist(["motte_app"]) && google_sql_user.admin[0].name == "apply@example-project.iam"
    error_message = "A user without a role is an administrator of the instance."
  }

  assert {
    condition = alltrue([for m in [
      google_storage_bucket_iam_member.server.role, google_secret_manager_secret_iam_member.server.role, google_project_iam_member.server_logs.role,
    ] : contains(["roles/storage.objectUser", "roles/secretmanager.secretAccessor", "roles/logging.logWriter"], m)])
    error_message = "The server account has a role that it does not need."
  }

  assert {
    condition     = google_project_iam_custom_role.export[0].permissions == toset(["cloudsql.instances.export", "cloudsql.instances.get"])
    error_message = "The backup account may only read and export the database."
  }

  assert {
    condition     = length(yamldecode(google_compute_instance_template.server.metadata["user-data"]).write_files) == 4
    error_message = "cloud-init cannot read the user data."
  }
}

run "stops_the_old_server_first" {
  command = plan

  assert {
    condition = [
      for p in google_compute_instance_group_manager.server.update_policy : [p.replacement_method, p.max_surge_fixed, p.max_unavailable_fixed]
    ] == [["RECREATE", 0, 1]]
    error_message = "An update must not run two servers by default."
  }
}

run "overlaps_with_a_margin_for_the_edge_check" {
  command = plan

  variables {
    overlap_updates = true
  }

  assert {
    condition = [
      for p in google_compute_instance_group_manager.server.update_policy : [p.replacement_method, p.max_surge_fixed, p.max_unavailable_fixed]
    ] == [["SUBSTITUTE", 1, 0]]
    error_message = "overlap_updates must start the new server before the old one stops."
  }

  assert {
    condition     = google_compute_health_check.group.healthy_threshold == 3
    error_message = "The README promises three answers in a row before the old server goes."
  }

  assert {
    condition = (
      (google_compute_health_check.group.healthy_threshold - 1) * google_compute_health_check.group.check_interval_sec >
      google_compute_health_check.edge.healthy_threshold * google_compute_health_check.edge.check_interval_sec + google_compute_health_check.edge.timeout_sec
    )
    error_message = "The group check can pass before the edge check had time to: the old server goes too early, and none serves."
  }
}

run "peers_come_first" {
  command = plan

  variables {
    peer_source_ranges    = [for i in range(11) : "192.0.2.${i}/32"]
    allowed_source_ranges = ["198.51.100.0/24"]
  }

  assert {
    condition = {
      for r in google_compute_security_policy.edge.rule : tostring(r.priority) => r.rate_limit_options[0].rate_limit_threshold[0].count if r.action == "throttle"
    } == { "1000" = 12000, "1001" = 12000, "2000" = 1200, "3000" = 1200 }
    error_message = "A peer must meet its higher limit before the general one."
  }

  assert {
    condition = [
      for r in google_compute_security_policy.edge.rule : [r.priority, r.match[0].expr[0].expression] if r.action == "throttle" && length(r.match[0].expr) > 0
    ] == [[3000, "request.path == '/ready'"]]
    error_message = "An address outside allowed_source_ranges, such as the uptime check, must reach /ready and nothing else."
  }

  assert {
    condition     = alltrue([for r in google_compute_security_policy.edge.rule : length(r.match[0].config[0].src_ip_ranges) <= 10 if length(r.match[0].config) > 0])
    error_message = "Cloud Armor takes at most 10 ranges in a rule."
  }
}

run "sends_only_other_paths_to_the_other_backend" {
  command = apply

  variables {
    other_paths_backend = "projects/example-project/global/backendServices/site"
  }

  assert {
    condition     = [for m in google_compute_url_map.motte.path_matcher : [m.default_service, m.path_rule[0].service]] == [[var.other_paths_backend, google_compute_backend_service.motte.id]]
    error_message = "The paths of motte must stay with motte, and every other path must not."
  }
}

run "stopped" {
  command = plan

  variables {
    server_count = 0
  }

  assert {
    condition     = google_compute_instance_group_manager.server.target_size == 0
    error_message = "server_count = 0 must stop the server."
  }
}

run "refuses_a_new_database_without_an_admin" {
  command = plan

  plan_options {
    replace = [google_sql_database.motte]
  }

  variables {
    database_admin = null
  }

  expect_failures = [terraform_data.database_checked]
}

run "removes_the_database_admin" {
  command = plan

  variables {
    database_admin = null
  }

  assert {
    condition     = length(google_sql_user.admin) == 0 && google_sql_database_instance.motte.settings[0].data_api_access == "DISALLOW_DATA_API"
    error_message = "null must remove the administrator and turn the Data API off."
  }
}

run "refuses_a_tag" {
  command = plan

  variables {
    motte_image = "ghcr.io/majorcontext/motte:latest"
  }

  expect_failures = [var.motte_image]
}

run "refuses_a_secret_setting" {
  command = plan

  variables {
    environment = { MOTTE_TOKEN = "example" }
  }

  expect_failures = [var.environment]
}

run "refuses_a_listener_of_its_own" {
  command = plan

  variables {
    environment = { MOTTE_METRICS = ":9090" }
  }

  expect_failures = [var.environment]
}
