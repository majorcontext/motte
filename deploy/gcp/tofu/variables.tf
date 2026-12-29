variable "project_id" {
  type        = string
  description = "ID of the Google Cloud project. Every resource of the module is in it."
}

variable "region" {
  type        = string
  default     = "us-east1"
  description = "Region of the server, the database, the buckets and the backup job."
}

variable "zone" {
  type        = string
  default     = "us-east1-b"
  description = "Zone of the server and the database. It belongs to region."
}

variable "name" {
  type        = string
  default     = "motte"
  description = "Prefix of the resource names."

  validation {
    condition     = can(regex("^[a-z]([a-z0-9-]{0,18}[a-z0-9])?$", var.name))
    error_message = "name must be 1 to 20 lowercase letters, digits and inner hyphens, and start with a letter."
  }
}

variable "hostname" {
  type        = string
  description = "Public hostname, for example motte.example.com. Callers store https://hostname and no other address."
}

variable "bucket_name" {
  type        = string
  description = "Name of the object bucket. Bucket names are global. The bucket of the database exports for the outside backup has the suffix -exports."
}

variable "motte_image" {
  type        = string
  description = "Container image of motte with its digest, for example ghcr.io/majorcontext/motte@sha256:DIGEST."

  validation {
    condition     = can(regex("^[^@ ]+@sha256:[0-9a-f]{64}$", var.motte_image))
    error_message = "motte_image must name the image by digest: NAME@sha256:DIGEST."
  }
}

variable "trusted_keys" {
  type = list(object({
    kid    = string
    key    = string
    scopes = list(string)
  }))
  description = "Public keys that motte trusts, the value of MOTTE_TRUSTED_KEYS. They are no secret."

  validation {
    condition     = length(var.trusted_keys) > 0
    error_message = "motte does not start without a trusted key."
  }
}

variable "environment" {
  type        = map(string)
  default     = {}
  description = "More MOTTE_ settings of the server. The values are in the state and in the metadata of the VM, so they must hold no secret."

  validation {
    condition = alltrue([for k, v in var.environment :
      can(regex("^(MOTTE|OTEL)_[A-Z0-9_]+$", k)) && !strcontains(v, "\n") && !contains([
        "MOTTE_LISTEN", "MOTTE_META", "MOTTE_DATABASE_URL", "MOTTE_BUCKET_KIND", "MOTTE_BUCKET",
        "MOTTE_TRUSTED_KEYS", "MOTTE_AUDIENCE", "MOTTE_MAINTENANCE", "MOTTE_COMPACTION", "MOTTE_COMPACTION_GRACE",
        "MOTTE_TOKEN", "MOTTE_D1_TOKEN", "MOTTE_METRICS",
      ], k)
    ])
    error_message = "environment takes MOTTE_ and OTEL_ names on one line, and no name that the module sets, that holds a secret or that needs a port of its own."
  }
}

variable "server_count" {
  type        = number
  default     = 1
  description = "1 runs the server and 0 stops it. The data stays."

  validation {
    condition     = contains([0, 1], var.server_count)
    error_message = "server_count must be 0 or 1."
  }
}

variable "overlap_updates" {
  type        = bool
  default     = false
  description = "Start the new VM before the old one stops. Set it to true only for an update whose two releases may serve together."
}

variable "maintenance" {
  type        = string
  default     = "on"
  description = "Value of MOTTE_MAINTENANCE: on or pause."

  validation {
    condition     = contains(["on", "pause"], var.maintenance)
    error_message = "maintenance must be on or pause."
  }
}

variable "machine_type" {
  type        = string
  default     = "e2-medium"
  description = "Machine type of the server, amd64. motte needs 2 GiB at its bound, so the machine needs 4 GB."
}

variable "disk_size_gb" {
  type        = number
  default     = 20
  description = "Boot disk of the server in GB. It holds the images, the logs and the scratch files, and no data that must stay."
}

variable "cos_image_family" {
  type        = string
  default     = "cos-133-lts"
  description = "Container-Optimized OS family. Each new VM starts from the newest image of the family."
}

variable "rollout" {
  type        = string
  default     = "1"
  description = "Any text. A change replaces the VM, and so installs the newest image of cos_image_family."
}

variable "database_tier" {
  type        = string
  default     = "db-g1-small"
  description = "Cloud SQL machine type. db-custom-1-3840 is the smallest one that the Cloud SQL SLA covers."
}

variable "database_admin" {
  type        = string
  description = "Account that runs the apply, as user:EMAIL or serviceAccount:EMAIL. It becomes an administrator of the database and limits the user of the server. After an apply that made the database, null removes it and turns the Data API off."

  validation {
    condition     = var.database_admin == null || can(regex("^(user|serviceAccount):[^A-Z: ]+@[^A-Z: ]+$", var.database_admin))
    error_message = "database_admin must be user:EMAIL or serviceAccount:EMAIL, in lowercase."
  }
}

variable "database_password_version" {
  type        = number
  default     = 1
  description = "Raise it by 1 to make a new database password and replace the VM."
}

variable "deletion_protection" {
  type        = bool
  default     = true
  description = "Refuse to delete the database, and the buckets while they hold objects. Set it to false only for a test."
}

variable "allowed_source_ranges" {
  type        = list(string)
  default     = ["*"]
  description = "Address ranges that reach the server. The default is every address. Use your own address for a restored server. /ready answers every address."

  validation {
    condition     = length(var.allowed_source_ranges) > 0
    error_message = "allowed_source_ranges needs at least one range."
  }
}

variable "requests_per_minute" {
  type        = number
  default     = 1200
  description = "Most requests of one address in a minute."
}

variable "peer_source_ranges" {
  type        = list(string)
  default     = []
  description = "Address ranges of the other motte servers and of other trusted machines. They get peer_requests_per_minute."

  validation {
    condition     = !contains(var.peer_source_ranges, "*")
    error_message = "peer_source_ranges takes ranges and not *."
  }
}

variable "peer_requests_per_minute" {
  type        = number
  default     = 12000
  description = "Most requests of one address of peer_source_ranges in a minute."
}

variable "other_paths_backend" {
  type        = string
  default     = null
  description = "ID of a global backend service that gets every path that motte does not serve, for example a web site on the same hostname. It needs its own security policy. null sends every path to motte, which answers 404."
}

variable "backup" {
  type = object({
    endpoint = string
    bucket   = string
    region   = optional(string, "auto")
    prefix   = optional(string, "motte")
    schedule = optional(string, "17 3 * * *")
  })
  default     = null
  description = "S3-compatible bucket outside Google for the backups: the https endpoint, the bucket, its region, a key prefix, and the schedule in UTC. null makes no copy outside the project."

  validation {
    condition     = var.backup == null ? true : startswith(var.backup.endpoint, "https://")
    error_message = "backup.endpoint must be an https URL."
  }
}

variable "database_backup_days" {
  type        = number
  default     = 7
  description = "How many daily backups Cloud SQL keeps. A restore to any other moment reaches 7 days back, whatever this is."

  validation {
    condition     = var.database_backup_days >= 7 && var.database_backup_days <= 90 && floor(var.database_backup_days) == var.database_backup_days
    error_message = "database_backup_days must be a whole number from 7 to 90."
  }
}

variable "object_soft_delete_days" {
  type        = number
  default     = 7
  description = "How many days the object bucket keeps a deleted object. At least database_backup_days."

  validation {
    condition     = var.object_soft_delete_days >= var.database_backup_days && var.object_soft_delete_days <= 90 && floor(var.object_soft_delete_days) == var.object_soft_delete_days
    error_message = "object_soft_delete_days must be a whole number from database_backup_days to 90: an older database names objects that are gone."
  }
}

variable "backup_image" {
  type        = string
  default     = "docker.io/rclone/rclone:1.76.1@sha256:62dae32d3bf7a5d665b6bdb184ae8a154f94a4ef3481de0172d9f25768166134"
  description = "Container image of the backup job with its digest. It holds rclone and a BusyBox shell."

  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.backup_image))
    error_message = "backup_image must name the image by digest."
  }
}

variable "notification_channels" {
  type        = list(string)
  default     = []
  description = "Names of the Cloud Monitoring notification channels that get the alerts: projects/PROJECT_ID/notificationChannels/ID."
}
