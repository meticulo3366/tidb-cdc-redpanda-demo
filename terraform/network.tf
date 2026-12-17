data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs = slice(data.aws_availability_zones.available.names, 0, 3)
}

resource "aws_vpc" "this" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = var.name }
}

resource "aws_internet_gateway" "this" {
  vpc_id = aws_vpc.this.id
  tags   = { Name = var.name }
}

# The host lives in a public subnet so it can pull images; only SSH from
# admin_cidr is allowed in. Aurora and MSK live in private subnets with no
# route to the internet.
resource "aws_subnet" "public" {
  vpc_id                  = aws_vpc.this.id
  cidr_block              = cidrsubnet(var.vpc_cidr, 8, 0)
  availability_zone       = local.azs[0]
  map_public_ip_on_launch = true
  tags                    = { Name = "${var.name}-public" }
}

resource "aws_subnet" "private" {
  count             = 3
  vpc_id            = aws_vpc.this.id
  cidr_block        = cidrsubnet(var.vpc_cidr, 8, 10 + count.index)
  availability_zone = local.azs[count.index]
  tags              = { Name = "${var.name}-private-${count.index}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.this.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.this.id
  }
  dynamic "route" {
    for_each = local.byoc_cidrs
    content {
      cidr_block                = route.value
      vpc_peering_connection_id = aws_vpc_peering_connection.byoc[0].id
    }
  }
  tags = { Name = "${var.name}-public" }
}

resource "aws_route_table_association" "public" {
  subnet_id      = aws_subnet.public.id
  route_table_id = aws_route_table.public.id
}

resource "aws_security_group" "host" {
  name        = "${var.name}-host"
  description = "Demo host: SSH from the admin CIDR only"
  vpc_id      = aws_vpc.this.id
  ingress {
    description = "SSH"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.admin_cidr]
  }
  # With BYOC: the managed pipelines write to TiDB and reporting PostgreSQL,
  # which the host publishes on its private IP (docker-compose.byoc.yml).
  dynamic "ingress" {
    for_each = { for p in [4000, 15433] : tostring(p) => p if local.byoc }
    content {
      description = "Redpanda BYOC pipelines"
      from_port   = ingress.value
      to_port     = ingress.value
      protocol    = "tcp"
      cidr_blocks = local.byoc_cidrs
    }
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "aurora" {
  name        = "${var.name}-aurora"
  description = "Aurora PostgreSQL: from the demo host only"
  vpc_id      = aws_vpc.this.id
  ingress {
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.host.id]
  }
  dynamic "ingress" {
    for_each = local.byoc_cidrs
    content {
      description = "Redpanda BYOC pipelines"
      from_port   = 5432
      to_port     = 5432
      protocol    = "tcp"
      cidr_blocks = [ingress.value]
    }
  }
}

resource "aws_security_group" "msk" {
  name        = "${var.name}-msk"
  description = "MSK TLS listener (mutual TLS): from the demo host only"
  vpc_id      = aws_vpc.this.id
  ingress {
    from_port       = 9094
    to_port         = 9094
    protocol        = "tcp"
    security_groups = [aws_security_group.host.id]
  }
  dynamic "ingress" {
    for_each = local.byoc_cidrs
    content {
      description = "Redpanda BYOC pipelines"
      from_port   = 9094
      to_port     = 9094
      protocol    = "tcp"
      cidr_blocks = [ingress.value]
    }
  }
}
