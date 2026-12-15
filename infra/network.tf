locals {
  azs     = slice(data.aws_availability_zones.available.names, 0, 2)
  subnets = { for i, az in local.azs : az => i }
  vpc_net = "10.48.0.0/16"
}

resource "aws_vpc" "cell" {
  cidr_block           = local.vpc_net
  enable_dns_hostnames = true
  enable_dns_support   = true
  tags                 = { Name = var.name }
}

resource "aws_subnet" "public" {
  for_each          = local.subnets
  vpc_id            = aws_vpc.cell.id
  availability_zone = each.key
  cidr_block        = cidrsubnet(local.vpc_net, 8, each.value)
}

resource "aws_subnet" "private" {
  for_each          = local.subnets
  vpc_id            = aws_vpc.cell.id
  availability_zone = each.key
  cidr_block        = cidrsubnet(local.vpc_net, 8, each.value + 10)
}

resource "aws_internet_gateway" "cell" {
  vpc_id = aws_vpc.cell.id
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.cell.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.cell.id
  }
}

resource "aws_route_table_association" "public" {
  for_each       = aws_subnet.public
  subnet_id      = each.value.id
  route_table_id = aws_route_table.public.id
}

resource "aws_eip" "nat" {
  domain = "vpc"
}

resource "aws_nat_gateway" "demo" {
  subnet_id     = aws_subnet.public[local.azs[0]].id
  allocation_id = aws_eip.nat.id
  depends_on    = [aws_internet_gateway.cell]
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.cell.id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.demo.id
  }
}

resource "aws_route_table_association" "private" {
  for_each       = aws_subnet.private
  subnet_id      = each.value.id
  route_table_id = aws_route_table.private.id
}

resource "aws_vpc_endpoint" "dynamo" {
  vpc_id            = aws_vpc.cell.id
  service_name      = "com.amazonaws.${var.region}.dynamodb"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow", Principal = "*", Action = [
        "dynamodb:GetItem", "dynamodb:Query", "dynamodb:PutItem", "dynamodb:DeleteItem", "dynamodb:ConditionCheckItem"
      ], Resource = [local.table_arn, "${local.table_arn}/index/frontier"]
    }]
  })
}

resource "aws_security_group" "groups" {
  for_each = toset(["alb", "app", "stub", "storage"])
  name     = "${var.name}-${each.key}"
  vpc_id   = aws_vpc.cell.id
}

resource "aws_vpc_security_group_ingress_rule" "https" {
  for_each          = var.ingress_cidrs
  security_group_id = aws_security_group.groups["alb"].id
  cidr_ipv4         = each.key
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

locals {
  ports = {
    gateway = { source = "alb", destination = "app", port = 8080 }
    stub    = { source = "app", destination = "stub", port = 8081 }
    nfs     = { source = "stub", destination = "storage", port = 2049 }
    model   = { source = "app", destination = "storage", port = 443 }
  }
  active_ports = { for name, rule in local.ports : name => rule if
    name == "gateway" || (var.provider_mode == "stub" && contains(["stub", "nfs"], name)) ||
  (var.provider_mode == "bedrock" && name == "model") }
}

resource "aws_vpc_security_group_ingress_rule" "internal" {
  for_each                     = local.active_ports
  security_group_id            = aws_security_group.groups[each.value.destination].id
  referenced_security_group_id = aws_security_group.groups[each.value.source].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.port
  to_port                      = each.value.port
}

resource "aws_vpc_security_group_egress_rule" "internal" {
  for_each                     = local.active_ports
  security_group_id            = aws_security_group.groups[each.value.source].id
  referenced_security_group_id = aws_security_group.groups[each.value.destination].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.port
  to_port                      = each.value.port
}

resource "aws_vpc_security_group_egress_rule" "https" {
  for_each          = toset(["app", "stub"])
  security_group_id = aws_security_group.groups[each.key].id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_endpoint" "bedrock" {
  count               = var.provider_mode == "bedrock" ? 1 : 0
  vpc_id              = aws_vpc.cell.id
  service_name        = "com.amazonaws.${var.region}.bedrock-runtime"
  vpc_endpoint_type   = "Interface"
  private_dns_enabled = true
  subnet_ids          = [for subnet in aws_subnet.private : subnet.id]
  security_group_ids  = [aws_security_group.groups["storage"].id]
}
