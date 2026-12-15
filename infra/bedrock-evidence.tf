resource "aws_cloudwatch_log_group" "bedrock_invocations" {
  count             = var.provider_mode == "bedrock" ? 1 : 0
  name              = "/bedrock/${var.name}/invocations"
  retention_in_days = 7
}

resource "aws_iam_role" "bedrock_log_delivery" {
  count = var.provider_mode == "bedrock" ? 1 : 0
  name  = "${var.name}-bedrock-logs"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "bedrock.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = {
        StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id }
        ArnLike = {
          "aws:SourceArn" = "arn:${data.aws_partition.current.partition}:bedrock:${var.region}:${data.aws_caller_identity.current.account_id}:*"
        }
      }
    }]
  })
}

resource "aws_iam_role_policy" "bedrock_log_delivery" {
  count = var.provider_mode == "bedrock" ? 1 : 0
  role  = aws_iam_role.bedrock_log_delivery[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
      Resource = "${aws_cloudwatch_log_group.bedrock_invocations[0].arn}:log-stream:aws/bedrock/modelinvocations"
    }]
  })
}

# Bedrock invocation logging applies across an account and Region. Activate it from the sandbox runbook.
output "bedrock_invocation_logging_config" {
  value = var.provider_mode == "bedrock" ? {
    cloudWatchConfig = {
      logGroupName = aws_cloudwatch_log_group.bedrock_invocations[0].name
      roleArn      = aws_iam_role.bedrock_log_delivery[0].arn
    }
    textDataDeliveryEnabled      = true
    imageDataDeliveryEnabled     = false
    embeddingDataDeliveryEnabled = false
    videoDataDeliveryEnabled     = false
    audioDataDeliveryEnabled     = false
  } : null
}

output "bedrock_gateway_role_arn" {
  value = var.provider_mode == "bedrock" ? aws_iam_role.task["gateway"].arn : null
}
