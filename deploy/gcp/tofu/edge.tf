locals {
  limits = concat(
    [for i, ranges in chunklist(var.peer_source_ranges, 10) : {
      priority    = 1000 + i
      ranges      = ranges
      count       = var.peer_requests_per_minute
      description = "Limit of the other servers."
    }],
    [for i, ranges in chunklist(var.allowed_source_ranges, 10) : {
      priority    = 2000 + i
      ranges      = ranges
      count       = var.requests_per_minute
      description = "Limit of every other client."
    }],
  )
}

resource "google_compute_global_address" "edge" {
  project = var.project_id
  name    = "${var.name}-edge"

  depends_on = [google_project_service.api]
}

resource "google_certificate_manager_dns_authorization" "motte" {
  project = var.project_id
  name    = var.name
  domain  = var.hostname

  depends_on = [google_project_service.api]
}

resource "google_certificate_manager_certificate" "motte" {
  project = var.project_id
  name    = var.name

  managed {
    domains            = [var.hostname]
    dns_authorizations = [google_certificate_manager_dns_authorization.motte.id]
  }
}

resource "google_certificate_manager_certificate_map" "motte" {
  project = var.project_id
  name    = var.name

  depends_on = [google_project_service.api]
}

resource "google_certificate_manager_certificate_map_entry" "motte" {
  project      = var.project_id
  name         = var.name
  map          = google_certificate_manager_certificate_map.motte.name
  hostname     = var.hostname
  certificates = [google_certificate_manager_certificate.motte.id]
}

resource "google_compute_security_policy" "edge" {
  project = var.project_id
  name    = "${var.name}-edge"
  type    = "CLOUD_ARMOR"

  # A list of what passes, because motte decodes %6d in a path and a rule that names /metrics would miss /%6detrics.
  rule {
    priority    = 100
    action      = "deny(404)"
    description = "Only the API, git and the health routes. /metrics needs no grant and stays private."

    match {
      expr {
        expression = "!(request.path.startsWith('/v1/') || request.path.startsWith('/git/') || request.path == '/health' || request.path == '/ready')"
      }
    }
  }

  dynamic "rule" {
    for_each = local.limits

    content {
      priority    = rule.value.priority
      action      = "throttle"
      description = rule.value.description

      match {
        versioned_expr = "SRC_IPS_V1"

        config {
          src_ip_ranges = rule.value.ranges
        }
      }

      rate_limit_options {
        conform_action = "allow"
        exceed_action  = "deny(429)"
        enforce_on_key = "IP"

        rate_limit_threshold {
          count        = rule.value.count
          interval_sec = 60
        }
      }
    }
  }

  # The uptime check of Google comes from many addresses, which allowed_source_ranges does not hold.
  dynamic "rule" {
    for_each = contains(var.allowed_source_ranges, "*") ? [] : [var.requests_per_minute]

    content {
      priority    = 3000
      action      = "throttle"
      description = "/ready for every other address."

      match {
        expr {
          expression = "request.path == '/ready'"
        }
      }

      rate_limit_options {
        conform_action = "allow"
        exceed_action  = "deny(429)"
        enforce_on_key = "IP"

        rate_limit_threshold {
          count        = rule.value
          interval_sec = 60
        }
      }
    }
  }

  rule {
    priority    = 2147483647
    action      = "deny(403)"
    description = "An address outside allowed_source_ranges."

    match {
      versioned_expr = "SRC_IPS_V1"

      config {
        src_ip_ranges = ["*"]
      }
    }
  }

  depends_on = [google_project_service.api]
}

resource "google_compute_health_check" "edge" {
  project             = var.project_id
  name                = "${var.name}-edge"
  check_interval_sec  = 10
  timeout_sec         = 5
  healthy_threshold   = 1
  unhealthy_threshold = 3

  http_health_check {
    port         = 8080
    request_path = "/ready"
  }

  depends_on = [google_project_service.api]
}

resource "google_compute_backend_service" "motte" {
  project                         = var.project_id
  name                            = var.name
  load_balancing_scheme           = "EXTERNAL_MANAGED"
  protocol                        = "HTTP"
  port_name                       = "http"
  timeout_sec                     = 3600
  connection_draining_timeout_sec = 300
  health_checks                   = [google_compute_health_check.edge.id]
  security_policy                 = google_compute_security_policy.edge.id

  backend {
    group           = google_compute_instance_group_manager.server.instance_group
    balancing_mode  = "UTILIZATION"
    capacity_scaler = 1
  }

  # The log of a denied request is a sample of this log, so a lower rate loses some.
  log_config {
    enable      = true
    sample_rate = 1
  }
}

resource "google_compute_url_map" "motte" {
  project         = var.project_id
  name            = var.name
  default_service = google_compute_backend_service.motte.id

  dynamic "host_rule" {
    for_each = var.other_paths_backend == null ? [] : [1]

    content {
      hosts        = ["*"]
      path_matcher = "paths"
    }
  }

  dynamic "path_matcher" {
    for_each = var.other_paths_backend == null ? [] : [var.other_paths_backend]

    content {
      name            = "paths"
      default_service = path_matcher.value

      # Each route of motte, also /metrics, so that the policy of its backend still answers 404.
      path_rule {
        paths   = ["/v1", "/v1/*", "/git", "/git/*", "/health", "/ready", "/metrics"]
        service = google_compute_backend_service.motte.id
      }
    }
  }
}

resource "google_compute_ssl_policy" "motte" {
  project         = var.project_id
  name            = var.name
  profile         = "MODERN"
  min_tls_version = "TLS_1_2"

  depends_on = [google_project_service.api]
}

resource "google_compute_target_https_proxy" "motte" {
  project         = var.project_id
  name            = var.name
  url_map         = google_compute_url_map.motte.id
  ssl_policy      = google_compute_ssl_policy.motte.id
  certificate_map = "//certificatemanager.googleapis.com/${google_certificate_manager_certificate_map.motte.id}"

  depends_on = [google_certificate_manager_certificate_map_entry.motte]
}

# No rule listens on port 80: git would send a grant in clear text before a redirect.
resource "google_compute_global_forwarding_rule" "motte" {
  project               = var.project_id
  name                  = var.name
  load_balancing_scheme = "EXTERNAL_MANAGED"
  ip_address            = google_compute_global_address.edge.id
  port_range            = "443"
  target                = google_compute_target_https_proxy.motte.id
}
