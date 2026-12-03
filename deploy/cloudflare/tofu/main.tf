locals {
  r2_object_write_group = "2efd5506f9c8494dacb1fa10a3e7d5b6"
}

resource "cloudflare_r2_bucket" "packs" {
  account_id = var.account_id
  name       = var.bucket_name
}

resource "cloudflare_d1_database" "meta" {
  account_id = var.account_id
  name       = var.d1_name
}

resource "cloudflare_account_token" "r2" {
  account_id = var.account_id
  name       = "${var.name_prefix}-r2-${var.bucket_name}"

  policies = [{
    effect = "allow"
    permission_groups = [{
      id = local.r2_object_write_group
    }]
    resources = jsonencode({
      "com.cloudflare.edge.r2.bucket.${var.account_id}_default_${cloudflare_r2_bucket.packs.name}" = "*"
    })
  }]
}

resource "cloudflare_zero_trust_access_service_token" "git" {
  account_id = var.account_id
  name       = "${var.name_prefix}-git"
  duration   = var.service_token_duration
}

resource "cloudflare_zero_trust_access_policy" "people" {
  account_id = var.account_id
  name       = "${var.name_prefix}-people"
  decision   = "allow"

  include = [for email in var.access_emails : {
    email = { email = email }
  }]
}

resource "cloudflare_zero_trust_access_policy" "git" {
  account_id = var.account_id
  name       = "${var.name_prefix}-git"
  decision   = "non_identity"

  include = [{
    service_token = { token_id = cloudflare_zero_trust_access_service_token.git.id }
  }]
}

resource "cloudflare_zero_trust_access_application" "motte" {
  zone_id = var.zone_id
  name    = var.name_prefix
  type    = "self_hosted"
  domain  = var.hostname

  policies = [
    { id = cloudflare_zero_trust_access_policy.people.id, precedence = 1 },
    { id = cloudflare_zero_trust_access_policy.git.id, precedence = 2 },
  ]
}
