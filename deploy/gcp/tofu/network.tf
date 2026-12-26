resource "google_compute_network" "motte" {
  project                 = var.project_id
  name                    = var.name
  auto_create_subnetworks = false

  depends_on = [google_project_service.api]
}

resource "google_compute_subnetwork" "motte" {
  project                  = var.project_id
  name                     = var.name
  region                   = var.region
  network                  = google_compute_network.motte.id
  ip_cidr_range            = "10.10.0.0/24"
  private_ip_google_access = true
}

resource "google_compute_router" "motte" {
  project = var.project_id
  name    = var.name
  region  = var.region
  network = google_compute_network.motte.id
}

resource "google_compute_router_nat" "motte" {
  project                            = var.project_id
  name                               = var.name
  region                             = var.region
  router                             = google_compute_router.motte.name
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"

  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}

# The load balancer and its health checks reach the VM from these ranges of Google. No rule opens SSH.
resource "google_compute_firewall" "load_balancer" {
  project                 = var.project_id
  name                    = "${var.name}-load-balancer"
  network                 = google_compute_network.motte.id
  direction               = "INGRESS"
  source_ranges           = ["35.191.0.0/16", "130.211.0.0/22"]
  target_service_accounts = [google_service_account.server.email]

  allow {
    protocol = "tcp"
    ports    = ["8080"]
  }
}

resource "google_compute_global_address" "database" {
  project       = var.project_id
  name          = "${var.name}-database"
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = 20
  network       = google_compute_network.motte.id
}

resource "google_service_networking_connection" "database" {
  network                 = google_compute_network.motte.id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.database.name]
}
