# VPC peering between the Redpanda BYOC VPC and the app VPC, following
# Redpanda's "Add a BYOC VPC Peering Connection on AWS": a BYOC cluster runs
# in this account, so you create the peering and the routes on
# both sides. The Redpanda VPC carries the tag Name=network-<network id> and
# its private route tables the tag purpose=private.
#
# The provider does not output the BYOC VPC ID, so it is looked up by tag.
# That lookup needs the network ID at plan time, so peering is applied after
# the cluster exists (make aws-apply runs the phases). Cluster hostnames
# resolve through public DNS to private addresses: no DNS setup is needed.

data "aws_vpc" "redpanda" {
  count = var.enable_byoc_peering ? 1 : 0

  tags = {
    Name = "network-${redpanda_network.this.id}"
  }
}

data "aws_route_tables" "redpanda_private" {
  count = var.enable_byoc_peering ? 1 : 0

  vpc_id = data.aws_vpc.redpanda[0].id

  tags = {
    purpose = "private"
  }
}

resource "aws_vpc_peering_connection" "redpanda" {
  count = var.enable_byoc_peering ? 1 : 0

  vpc_id      = data.aws_vpc.redpanda[0].id
  peer_vpc_id = aws_vpc.app.id
  auto_accept = true

  tags = { Name = "${local.name}-redpanda-to-app" }

  # Destroy the peering and its routes before the cluster (Redpanda's
  # guidance), and never create it before the cluster's VPC is complete.
  depends_on = [redpanda_cluster.this]

  lifecycle {
    precondition {
      condition     = data.aws_vpc.redpanda[0].cidr_block == var.redpanda_cidr
      error_message = "The Redpanda VPC CIDR does not match redpanda_cidr; check the network ID and region."
    }
  }
}

resource "aws_route" "redpanda_to_app" {
  for_each = var.enable_byoc_peering ? toset(data.aws_route_tables.redpanda_private[0].ids) : toset([])

  route_table_id            = each.value
  destination_cidr_block    = var.app_vpc_cidr
  vpc_peering_connection_id = aws_vpc_peering_connection.redpanda[0].id
}

resource "aws_route" "app_to_redpanda" {
  for_each = var.enable_byoc_peering ? aws_route_table.private : {}

  route_table_id            = each.value.id
  destination_cidr_block    = var.redpanda_cidr
  vpc_peering_connection_id = aws_vpc_peering_connection.redpanda[0].id
}
