output "r2_account_id" {
  value       = var.account_id
  description = "Value of the Worker var R2_ACCOUNT_ID."
}

output "r2_bucket" {
  value       = cloudflare_r2_bucket.packs.name
  description = "Value of the Worker var R2_BUCKET."
}

output "r2_access_key_id" {
  value       = cloudflare_account_token.r2.id
  description = "Value of the Worker secret R2_ACCESS_KEY_ID."
}

output "r2_secret_access_key" {
  value       = sha256(cloudflare_account_token.r2.value)
  sensitive   = true
  description = "Value of the Worker secret R2_SECRET_ACCESS_KEY: the SHA-256 of the token value."
}

output "d1_database_id" {
  value       = cloudflare_d1_database.meta.id
  description = "Value of database_id in the d1proxy wrangler config."
}

output "d1_database_name" {
  value       = cloudflare_d1_database.meta.name
  description = "Value of database_name in the d1proxy wrangler config."
}

output "access_aud" {
  value       = cloudflare_zero_trust_access_application.motte.aud
  description = "Value of the Worker var MOTTE_OIDC_AUDIENCE."
}

output "oidc_issuer" {
  value       = "https://${var.team_domain}"
  description = "Value of the Worker var MOTTE_OIDC_ISSUER."
}

output "oidc_keys_url" {
  value       = "https://${var.team_domain}/cdn-cgi/access/certs"
  description = "Value of the Worker var MOTTE_OIDC_KEYS_URL."
}

output "service_token_client_id" {
  value       = cloudflare_zero_trust_access_service_token.git.client_id
  description = "Value of the CF-Access-Client-Id header of a non-browser client."
}

output "service_token_client_secret" {
  value       = cloudflare_zero_trust_access_service_token.git.client_secret
  sensitive   = true
  description = "Value of the CF-Access-Client-Secret header of a non-browser client."
}
