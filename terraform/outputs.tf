output "host_public_ip" {
  value = aws_instance.host.public_ip
}

output "ssh" {
  value = "ssh -i ~/.ssh/tidb-cdc-demo ubuntu@${aws_instance.host.public_ip}"
}

output "tunnel" {
  description = "Grafana on localhost:3000, Redpanda Console on localhost:8080"
  value       = "ssh -i ~/.ssh/tidb-cdc-demo -N -L 3000:127.0.0.1:3000 -L 8080:127.0.0.1:8080 ubuntu@${aws_instance.host.public_ip}"
}

output "aurora_endpoint" {
  value = aws_rds_cluster.aurora.endpoint
}

output "msk_bootstrap_brokers_tls" {
  value = aws_msk_cluster.this.bootstrap_brokers_tls
}

output "aurora_admin_password" {
  value     = random_password.aurora_admin.result
  sensitive = true
}

output "cdc_password" {
  value     = random_password.cdc.result
  sensitive = true
}

output "client_cert_pem" {
  value = aws_acmpca_certificate.client.certificate
}

output "client_cert_chain_pem" {
  value = aws_acmpca_certificate.client.certificate_chain
}

output "client_key_pem" {
  value     = tls_private_key.client.private_key_pem
  sensitive = true
}

output "host_private_ip" {
  value = aws_instance.host.private_ip
}

output "byoc_peering_id" {
  value = local.byoc ? aws_vpc_peering_connection.byoc[0].id : ""
}

output "byoc_cluster_id" {
  value = var.byoc_cluster_id
}
