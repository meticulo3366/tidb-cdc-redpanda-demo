# Optional: peer the VPC of a Redpanda BYOC cluster in this account with the
# demo VPC, following Redpanda's procedure for BYOC on AWS: the peering is
# requested from the Redpanda VPC (tagged Name=network-<network id>), and both
# sides get a route to the other's CIDR. In the Redpanda VPC the route goes in
# every route table of the network: the pipelines run in subnets tagged
# purpose=private, and the brokers answer from subnets that use the VPC's main
# route table, so without it their replies leave by the internet gateway. Off
# unless var.byoc_network_id is set.

locals {
  byoc = var.byoc_network_id != ""
  # Read by the dynamic ingress blocks in network.tf.
  byoc_cidrs = local.byoc ? [data.aws_vpc.byoc[0].cidr_block] : []
}

data "aws_vpc" "byoc" {
  count = local.byoc ? 1 : 0
  tags  = { Name = "network-${var.byoc_network_id}" }
}

data "aws_route_tables" "byoc" {
  count  = local.byoc ? 1 : 0
  vpc_id = data.aws_vpc.byoc[0].id
  tags   = { Name = "network-${var.byoc_network_id}" }
}

resource "aws_vpc_peering_connection" "byoc" {
  count       = local.byoc ? 1 : 0
  vpc_id      = data.aws_vpc.byoc[0].id
  peer_vpc_id = aws_vpc.this.id
  auto_accept = true # same account and region
  tags        = { Name = "${var.name}-byoc" }
}

resource "aws_route" "byoc_to_demo" {
  for_each                  = local.byoc ? toset(data.aws_route_tables.byoc[0].ids) : toset([])
  route_table_id            = each.value
  destination_cidr_block    = aws_vpc.this.cidr_block
  vpc_peering_connection_id = aws_vpc_peering_connection.byoc[0].id
}

# The private subnets (Aurora, MSK) use the VPC's main route table. The public
# subnet's route table (the host) gets its route inline in network.tf, because
# a route table with inline routes cannot also have aws_route resources.
resource "aws_route" "demo_private_to_byoc" {
  count                     = local.byoc ? 1 : 0
  route_table_id            = aws_vpc.this.main_route_table_id
  destination_cidr_block    = data.aws_vpc.byoc[0].cidr_block
  vpc_peering_connection_id = aws_vpc_peering_connection.byoc[0].id
}
