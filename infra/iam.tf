locals {
  roles = var.provider_mode == "stub" ? toset(["gateway", "reconciler", "stub"]) : toset(["gateway", "reconciler"])
  assume_ecs = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole",
      Condition = { StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id } }
    }]
  })
  allow_table = {
    Effect   = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:DeleteItem", "dynamodb:ConditionCheckItem"],
    Resource = local.table_arn
  }
  allow_traces = {
    Effect = "Allow", Action = ["xray:PutTraceSegments", "xray:PutTelemetryRecords"], Resource = "*"
  }
}

resource "aws_iam_role" "execution" {
  name               = "${var.name}-execution"
  assume_role_policy = local.assume_ecs
}

resource "aws_iam_role_policy" "execution" {
  role = aws_iam_role.execution.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      { Effect = "Allow", Action = "ecr:GetAuthorizationToken", Resource = "*" },
      { Effect = "Allow", Action = ["ecr:BatchCheckLayerAvailability", "ecr:GetDownloadUrlForLayer", "ecr:BatchGetImage"],
      Resource = aws_ecr_repository.gateway.arn },
      { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"],
      Resource = "${aws_cloudwatch_log_group.cell.arn}:log-stream:*" }
      ], var.provider_mode == "stub" ? [{
        Effect = "Allow", Action = "secretsmanager:GetSecretValue", Resource = var.stub_secret_arn
        }] : [], var.secret_kms_key_arn != "" ? [{
        Effect = "Allow", Action = "kms:Decrypt", Resource = var.secret_kms_key_arn
    }] : [])
  })
}

resource "aws_iam_role" "task" {
  for_each = local.roles
  name     = "${var.name}-${each.key}"
  assume_role_policy = var.provider_mode == "bedrock" && var.sandbox_drill_principal_arn != "" ? jsonencode({
    Version = "2012-10-17"
    Statement = concat(jsondecode(local.assume_ecs).Statement, [{
      Effect    = "Allow"
      Principal = { AWS = var.sandbox_drill_principal_arn }
      Action    = "sts:AssumeRole"
    }])
  }) : local.assume_ecs

  lifecycle {
    precondition {
      condition = (var.sandbox_drill_principal_arn == "" || (
        var.provider_mode == "bedrock" &&
        try(split(":", var.sandbox_drill_principal_arn)[4], "") == data.aws_caller_identity.current.account_id
      ))
      error_message = "Drill trust requires a Bedrock sandbox and a principal in the same AWS account."
    }
  }
}

resource "aws_iam_role_policy" "task" {
  for_each = local.roles
  role     = aws_iam_role.task[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      each.key == "stub" ? [] : [local.allow_table, local.allow_traces],
      each.key == "reconciler" ? [{
        Effect = "Allow", Action = "dynamodb:Query", Resource = "${local.table_arn}/index/frontier"
      }] : [],
      each.key == "reconciler" && var.provider_mode == "bedrock" ? [{
        Effect   = "Allow", Action = ["logs:FilterLogEvents"],
        Resource = "${aws_cloudwatch_log_group.bedrock_invocations[0].arn}:*"
      }] : [],
      each.key == "gateway" && var.provider_mode == "bedrock" ? [{
        Effect   = "Allow", Action = ["bedrock:InvokeModel", "bedrock:CountTokens"],
        Resource = "arn:${data.aws_partition.current.partition}:bedrock:${var.region}::foundation-model/amazon.nova-micro-v1:0"
      }] : [],
      each.key == "stub" ? [{
        Effect    = "Allow", Action = ["elasticfilesystem:ClientMount", "elasticfilesystem:ClientWrite"],
        Resource  = aws_efs_file_system.journal[0].arn
        Condition = { StringEquals = { "elasticfilesystem:AccessPointArn" = aws_efs_access_point.journal[0].arn } }
      }] : []
    )
  })
}
