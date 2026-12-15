locals {
  alarms = {
    UsageBreach    = { pattern = "{ $.fields.message = \"usage exceeded reserved contract\" }", threshold = 0 }
    StoreUncertain = { pattern = "{ $.fields.message = \"DynamoDB transaction uncertain\" }", threshold = 4 }
    FrontierLag    = { pattern = "{ $.fields.age_secs > 300 }", threshold = 0 }
  }
}

resource "aws_cloudwatch_log_metric_filter" "signal" {
  for_each       = local.alarms
  name           = each.key
  pattern        = each.value.pattern
  log_group_name = aws_cloudwatch_log_group.cell.name
  metric_transformation {
    name          = each.key
    namespace     = "Gateway/${var.name}"
    value         = "1"
    default_value = 0
  }
}

resource "aws_cloudwatch_metric_alarm" "signal" {
  for_each            = local.alarms
  alarm_name          = "${var.name}-${each.key}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = each.value.threshold
  metric_name         = aws_cloudwatch_log_metric_filter.signal[each.key].metric_transformation[0].name
  namespace           = "Gateway/${var.name}"
  period              = 60
  statistic           = "Sum"
  treat_missing_data  = "notBreaching"
  alarm_actions       = var.alarm_actions
}

resource "aws_cloudwatch_dashboard" "cell" {
  dashboard_name = var.name
  dashboard_body = jsonencode({
    widgets = [
      { type = "metric", width = 12, height = 6, properties = {
        title = "Ledger capacity and contention", region = var.region, period = 60, stat = "Sum",
        metrics = [for metric in ["ConsumedWriteCapacityUnits", "ConsumedReadCapacityUnits", "WriteThrottleEvents", "TransactionConflict"] : [
          "AWS/DynamoDB", metric, "TableName", local.table_name
        ]]
      } },
      { type = "metric", width = 12, height = 6, properties = {
        title = "Ingress volume and target errors", region = var.region, period = 60, stat = "Sum",
        metrics = [for metric in ["RequestCount", "HTTPCode_Target_5XX_Count", "HTTPCode_ELB_5XX_Count"] : [
          "AWS/ApplicationELB", metric, "LoadBalancer", aws_lb.gateway.arn_suffix
        ]]
      } },
      { type = "log", width = 24, height = 6, properties = {
        title = "Attempt latency, admission and throttles", region = var.region,
        query = "SOURCE '${aws_cloudwatch_log_group.cell.name}' | filter ispresent(fields.elapsed_ms) | stats pct(fields.elapsed_ms,95) as completed_p95, pct(fields.queue_ms,95) as queue_p95, count(*) as work by bin(1m), fields.http_status"
      } }
    ]
  })
}

output "gateway_dns" {
  value = aws_lb.gateway.dns_name
}

output "ledger_table" {
  value = local.table_name
}

output "repository" {
  value = aws_ecr_repository.gateway.repository_url
}

output "log_group" {
  value = aws_cloudwatch_log_group.cell.name
}
