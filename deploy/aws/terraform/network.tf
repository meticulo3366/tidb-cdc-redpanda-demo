# Application VPC: three private subnets (one per zone ID shared with the
# Redpanda cluster) for Aurora, RDS, MSK and the TiDB host, plus one public
# subnet holding a NAT gateway so the host can pull images and reach SSM.
# Nothing in this VPC has a public IP; operators use SSM Session Manager.

resource "aws_vpc" "app" {
  cidr_block           = var.app_vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = { Name = "${local.name}-app" }
}

resource "aws_subnet" "private" {
  for_each = { for i, z in var.zone_ids : z => i }

  vpc_id               = aws_vpc.app.id
  availability_zone_id = each.key
  cidr_block           = cidrsubnet(var.app_vpc_cidr, 4, each.value)

  tags = { Name = "${local.name}-private-${each.key}", tier = "private" }
}

resource "aws_subnet" "public" {
  vpc_id               = aws_vpc.app.id
  availability_zone_id = var.zone_ids[0]
  cidr_block           = cidrsubnet(var.app_vpc_cidr, 8, 240)

  tags = { Name = "${local.name}-public-${var.zone_ids[0]}", tier = "public" }
}

resource "aws_internet_gateway" "app" {
  vpc_id = aws_vpc.app.id

  tags = { Name = "${local.name}-igw" }
}

resource "aws_eip" "nat" {
  domain = "vpc"

  tags = { Name = "${local.name}-nat" }
}

# One NAT gateway keeps the demo cheap; production would use one per zone.
resource "aws_nat_gateway" "app" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public.id

  tags = { Name = "${local.name}-nat" }

  depends_on = [aws_internet_gateway.app]
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.app.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.app.id
  }

  tags = { Name = "${local.name}-public" }
}

resource "aws_route_table_association" "public" {
  subnet_id      = aws_subnet.public.id
  route_table_id = aws_route_table.public.id
}

# One route table per private subnet, so routes to the Redpanda VPC can be
# managed per zone (peering.tf adds them).
resource "aws_route_table" "private" {
  for_each = aws_subnet.private

  vpc_id = aws_vpc.app.id

  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.app.id
  }

  tags = { Name = "${local.name}-private-${each.key}" }
}

resource "aws_route_table_association" "private" {
  for_each = aws_subnet.private

  subnet_id      = each.value.id
  route_table_id = aws_route_table.private[each.key].id
}

locals {
  private_subnet_ids = [for z in var.zone_ids : aws_subnet.private[z].id]

  # Sources allowed into the databases, TiDB and MSK: the app VPC itself
  # (TiDB host, TiCDC) and the Redpanda network, where Connect pipeline pods
  # take their addresses.
  data_client_cidrs = [var.app_vpc_cidr, var.redpanda_cidr]
}
