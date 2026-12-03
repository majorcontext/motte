variable "account_id" {
  type        = string
  description = "ID of the Cloudflare account."
}

variable "zone_id" {
  type        = string
  description = "ID of the zone that holds hostname. The module reads it and does not manage the zone."
}

variable "hostname" {
  type        = string
  description = "Public hostname of the deployment, for example motte.example.com."
}

variable "team_domain" {
  type        = string
  description = "Zero Trust team domain, for example example.cloudflareaccess.com, without a scheme."
}

variable "access_emails" {
  type        = list(string)
  description = "Email addresses that Cloudflare Access lets in."
}

variable "name_prefix" {
  type        = string
  default     = "motte"
  description = "Prefix of the names of the Access application, policies, service token and API token."
}

variable "bucket_name" {
  type        = string
  default     = "motte-packs"
  description = "Name of the R2 bucket."
}

variable "d1_name" {
  type        = string
  default     = "motte-meta"
  description = "Name of the D1 database."
}

variable "service_token_duration" {
  type        = string
  default     = "8760h"
  description = "Lifetime of the Access service token: 8760h, 17520h, 43800h, 87600h or forever."
}
