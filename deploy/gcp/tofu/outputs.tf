output "url" {
  value       = local.audience
  description = "Public URL, the value of MOTTE_AUDIENCE and of url in the MOTTE_HOMES of another server."
}

output "dns_records" {
  value = [
    {
      name = "${var.hostname}."
      type = "A"
      data = google_compute_global_address.edge.address
    },
    {
      name = google_certificate_manager_dns_authorization.motte.dns_resource_record[0].name
      type = google_certificate_manager_dns_authorization.motte.dns_resource_record[0].type
      data = google_certificate_manager_dns_authorization.motte.dns_resource_record[0].data
    },
  ]
  description = "DNS records to add. The second one proves the domain to the certificate authority and must stay."
}

output "bucket" {
  value       = google_storage_bucket.objects.name
  description = "Bucket of the objects."
}

output "exports_bucket" {
  value       = one(google_storage_bucket.exports[*].name)
  description = "Bucket of the database exports, null without the outside backup."
}

output "database_instance" {
  value       = google_sql_database_instance.motte.name
  description = "Cloud SQL instance."
}

output "server_service_account" {
  value       = google_service_account.server.email
  description = "Service account of the server."
}

output "backup_job" {
  value       = one(google_cloud_run_v2_job.backup[*].name)
  description = "Cloud Run job of the outside backup, null without it."
}

output "backup_key_secret" {
  value       = one(google_secret_manager_secret.backup[*].secret_id)
  description = "Empty secret that takes the key of the outside bucket, null without the outside backup."
}
