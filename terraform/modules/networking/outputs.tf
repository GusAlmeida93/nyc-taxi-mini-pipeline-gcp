output "vpc_id" {
  description = "The ID of the VPC"
  value       = google_compute_network.vpc.id
}

output "vpc_name" {
  description = "The name of the VPC"
  value       = google_compute_network.vpc.name
}

output "vpc_self_link" {
  description = "The self link of the VPC"
  value       = google_compute_network.vpc.self_link
}

output "subnet_id" {
  description = "The ID of the private subnet"
  value       = google_compute_subnetwork.private_subnet.id
}

output "subnet_name" {
  description = "The name of the private subnet"
  value       = google_compute_subnetwork.private_subnet.name
}

output "subnet_self_link" {
  description = "The self link of the private subnet"
  value       = google_compute_subnetwork.private_subnet.self_link
}

output "subnet_cidr" {
  description = "The CIDR range of the private subnet"
  value       = google_compute_subnetwork.private_subnet.ip_cidr_range
}

output "pods_range_name" {
  description = "The name of the secondary range for pods"
  value       = "pods"
}

output "services_range_name" {
  description = "The name of the secondary range for services"
  value       = "services"
}

output "router_name" {
  description = "The name of the Cloud Router"
  value       = google_compute_router.router.name
}

output "nat_name" {
  description = "The name of the Cloud NAT"
  value       = google_compute_router_nat.nat.name
}

output "private_service_connection" {
  description = "The private service connection for VPC peering"
  value       = google_service_networking_connection.private_service_connection
}
