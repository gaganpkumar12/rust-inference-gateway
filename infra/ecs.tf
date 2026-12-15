resource "aws_cloudwatch_log_group" "cell" {
  name              = "/ecs/${var.name}"
  retention_in_days = 14
}

resource "aws_ecs_cluster" "cell" {
  name = var.name
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_service_discovery_private_dns_namespace" "cell" {
  count = var.provider_mode == "stub" ? 1 : 0
  name  = "${var.name}.internal"
  vpc   = aws_vpc.cell.id
}

resource "aws_service_discovery_service" "stub" {
  count = var.provider_mode == "stub" ? 1 : 0
  name  = "stub"
  dns_config {
    namespace_id = aws_service_discovery_private_dns_namespace.cell[0].id
    dns_records {
      ttl  = 5
      type = "A"
    }
    routing_policy = "MULTIVALUE"
  }
}

locals {
  log_options = {
    "awslogs-group"  = aws_cloudwatch_log_group.cell.name
    "awslogs-region" = var.region
  }
  ledger_env = {
    LIVE_QUOTA_JSON              = var.live_quota_json
    AWS_REGION                   = var.region
    FRONTIER_SHARDS              = tostring(var.frontier_shards)
    TABLE_NAME                   = local.table_name
    PROVIDER                     = var.provider_mode
    PRICE_CARD_JSON              = var.price_card_json
    ROUTING_FILE_JSON            = var.routing_json
    JWT_ISSUER                   = var.jwt_issuer
    JWT_AUDIENCE                 = var.jwt_audience
    JWKS_URL                     = var.jwks_url
    PROVIDER_TIMEOUT_MS          = var.provider_mode == "stub" ? "1200" : "6500"
    STUB_URL                     = "http://stub.${var.name}.internal:8081"
    ADMISSIONS_DISABLED          = var.admissions_disabled ? "1" : "0"
    ENABLE_LIVE_BEDROCK          = var.allow_live_bedrock ? "1" : "0"
    BEDROCK_INVOCATION_LOG_GROUP = var.provider_mode == "bedrock" ? aws_cloudwatch_log_group.bedrock_invocations[0].name : ""
    BEDROCK_GATEWAY_ROLE_ARN     = var.provider_mode == "bedrock" ? aws_iam_role.task["gateway"].arn : ""
    OTEL_EXPORTER_OTLP_ENDPOINT  = "http://127.0.0.1:4317"
    RUST_LOG                     = "info,rust_inference_gateway=debug"
  }
  collector = {
    name        = "adot"
    image       = var.adot_image
    essential   = false
    environment = [{ name = "AOT_CONFIG_CONTENT", value = file("${path.module}/adot.yaml") }]
    logConfiguration = {
      logDriver = "awslogs"
      options   = merge(local.log_options, { "awslogs-stream-prefix" = "adot" })
    }
  }
}

resource "aws_ecs_task_definition" "role" {
  for_each                 = local.roles
  family                   = "${var.name}-${each.key}"
  cpu                      = each.key == "gateway" ? 1024 : 512
  memory                   = each.key == "gateway" ? 2048 : 1024
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task[each.key].arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = var.runtime_architecture
  }

  dynamic "volume" {
    for_each = each.key == "stub" ? [1] : []
    content {
      name = "journal"
      efs_volume_configuration {
        file_system_id     = aws_efs_file_system.journal[0].id
        transit_encryption = "ENABLED"
        authorization_config {
          access_point_id = aws_efs_access_point.journal[0].id
          iam             = "ENABLED"
        }
      }
    }
  }

  container_definitions = jsonencode(concat([{
    name                   = each.key
    image                  = var.image
    essential              = true
    command                = [each.key]
    stopTimeout            = 60
    user                   = "10001:10001"
    readonlyRootFilesystem = true
    environment = [for k, v in merge(each.key == "stub" ? tomap({
      STUB_JOURNAL          = "/journal"
      STUB_SCRIPT           = var.allow_scripted_stub_faults ? "1" : "0"
      ENABLE_SANDBOX_FAULTS = var.allow_scripted_stub_faults ? "1" : "0"
      RUST_LOG              = "info,rust_inference_gateway=debug"
      }) : tomap(local.ledger_env), {
      LISTEN = each.key == "stub" ? "0.0.0.0:8081" : "0.0.0.0:8080"
    }) : { name = k, value = v }]
    secrets = var.provider_mode == "stub" ? [{ name = "STUB_TOKEN", valueFrom = var.stub_secret_arn }] : []
    portMappings = each.key == "reconciler" ? [] : [{
      containerPort = each.key == "stub" ? 8081 : 8080
      protocol      = "tcp"
    }]
    mountPoints = each.key == "stub" ? [{ sourceVolume = "journal", containerPath = "/journal", readOnly = false }] : []
    logConfiguration = {
      logDriver = "awslogs"
      options   = merge(local.log_options, { "awslogs-stream-prefix" = each.key })
    }
  }], each.key == "stub" ? [] : [local.collector]))

  lifecycle {
    precondition {
      condition     = var.provider_mode == "bedrock" ? (var.allow_live_bedrock && can(jsondecode(var.live_quota_json).requests_per_minute)) : var.stub_secret_arn != ""
      error_message = "Bedrock requires explicit live approval. A stub cell requires the internal service token secret ARN."
    }
    precondition {
      condition     = var.restore_table_name == "" || (var.admissions_disabled && var.gateway_count == 0)
      error_message = "A restore table is available only to an isolated reconciler until the original accounting frontier has been rebuilt."
    }
  }
}

resource "aws_lb" "gateway" {
  name                       = var.name
  load_balancer_type         = "application"
  enable_deletion_protection = false
  drop_invalid_header_fields = true
  idle_timeout               = 35
  security_groups            = [aws_security_group.groups["alb"].id]
  subnets                    = [for subnet in aws_subnet.public : subnet.id]
}

resource "aws_lb_target_group" "gateway" {
  name                 = var.name
  target_type          = "ip"
  port                 = 8080
  protocol             = "HTTP"
  vpc_id               = aws_vpc.cell.id
  deregistration_delay = 45
  health_check {
    path                = "/readyz"
    matcher             = "200"
    interval            = 15
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.gateway.arn
  certificate_arn   = var.certificate_arn
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  port              = 443
  protocol          = "HTTPS"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.gateway.arn
  }
}

resource "aws_ecs_service" "role" {
  for_each        = local.roles
  name            = each.key
  cluster         = aws_ecs_cluster.cell.id
  launch_type     = "FARGATE"
  task_definition = aws_ecs_task_definition.role[each.key].arn
  desired_count   = each.key == "gateway" ? var.gateway_count : each.key == "stub" ? var.stub_count : var.reconciler_count

  network_configuration {
    subnets         = [for subnet in aws_subnet.private : subnet.id]
    security_groups = [aws_security_group.groups[each.key == "stub" ? "stub" : "app"].id]
  }

  dynamic "load_balancer" {
    for_each = each.key == "gateway" ? [1] : []
    content {
      target_group_arn = aws_lb_target_group.gateway.arn
      container_name   = "gateway"
      container_port   = 8080
    }
  }

  dynamic "service_registries" {
    for_each = each.key == "stub" ? [1] : []
    content {
      registry_arn = aws_service_discovery_service.stub[0].arn
    }
  }

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  health_check_grace_period_seconds = each.key == "gateway" ? 40 : null
  depends_on                        = [aws_lb_listener.https, aws_iam_role_policy.task, aws_iam_role_policy.execution, aws_efs_mount_target.journal]
}
