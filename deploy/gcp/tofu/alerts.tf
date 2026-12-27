resource "google_monitoring_uptime_check_config" "ready" {
  project      = var.project_id
  display_name = "${var.name} ready"
  timeout      = "10s"
  period       = "60s"

  http_check {
    path         = "/ready"
    port         = 443
    use_ssl      = true
    validate_ssl = true
  }

  monitored_resource {
    type = "uptime_url"
    labels = {
      project_id = var.project_id
      host       = var.hostname
    }
  }

  depends_on = [google_project_service.api]
}

resource "google_monitoring_alert_policy" "ready" {
  project               = var.project_id
  display_name          = "${var.name}: server not ready"
  combiner              = "OR"
  notification_channels = var.notification_channels

  conditions {
    display_name = "/ready fails from more than one place for 5 minutes"

    condition_threshold {
      filter                  = "resource.type = \"uptime_url\" AND metric.type = \"monitoring.googleapis.com/uptime_check/check_passed\" AND metric.labels.check_id = \"${google_monitoring_uptime_check_config.ready.uptime_check_id}\""
      comparison              = "COMPARISON_GT"
      threshold_value         = 1
      duration                = "300s"
      evaluation_missing_data = "EVALUATION_MISSING_DATA_ACTIVE"

      aggregations {
        alignment_period     = "60s"
        per_series_aligner   = "ALIGN_NEXT_OLDER"
        cross_series_reducer = "REDUCE_COUNT_FALSE"
        group_by_fields      = ["resource.label.host"]
      }

      trigger {
        count = 1
      }
    }
  }
}

resource "google_monitoring_alert_policy" "backup" {
  count = local.outside

  project               = var.project_id
  display_name          = "${var.name}: no backup"
  combiner              = "OR"
  notification_channels = var.notification_channels

  conditions {
    display_name = "No backup run succeeded in the last 26 hours"

    # A job that never runs writes no point, so the query counts an empty answer as 0. A run and its one retry
    # take up to 100 minutes, so two good runs can be more than 25 hours apart.
    condition_prometheus_query_language {
      query                     = "(sum(increase(run_googleapis_com:job_completed_execution_count{monitored_resource=\"cloud_run_job\",job_name=\"${local.backup_job}\",result=\"succeeded\"}[26h])) or vector(0)) < 1"
      duration                  = "0s"
      evaluation_interval       = "300s"
      disable_metric_validation = true
    }
  }

  depends_on = [google_project_service.api]
}
