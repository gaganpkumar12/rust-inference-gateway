data "aws_caller_identity" "current" {}

locals {
  table_name = var.restore_table_name != "" ? var.restore_table_name : aws_dynamodb_table.ledger.name
  table_arn = var.restore_table_name != "" ? join(":", [
    "arn", data.aws_partition.current.partition, "dynamodb", var.region, data.aws_caller_identity.current.account_id,
    "table/${var.restore_table_name}"
  ]) : aws_dynamodb_table.ledger.arn
}

resource "aws_dynamodb_table" "ledger" {
  name                        = "${var.name}-ledger"
  hash_key                    = "pk"
  billing_mode                = "PAY_PER_REQUEST"
  deletion_protection_enabled = true
  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "frontier_pk"
    type = "S"
  }
  attribute {
    name = "deadline"
    type = "S"
  }
  global_secondary_index {
    name = "frontier"
    key_schema {
      attribute_name = "frontier_pk"
      key_type       = "HASH"
    }
    key_schema {
      attribute_name = "deadline"
      key_type       = "RANGE"
    }
    projection_type = "KEYS_ONLY"
  }
  point_in_time_recovery {
    enabled                 = true
    recovery_period_in_days = 35
  }
  server_side_encryption {
    enabled = true
  }
}

resource "aws_ecr_repository" "gateway" {
  name                 = var.name
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_efs_file_system" "journal" {
  count     = var.provider_mode == "stub" ? 1 : 0
  encrypted = true
  tags      = { Name = "${var.name}-stub-journal" }
}

resource "aws_efs_mount_target" "journal" {
  for_each        = var.provider_mode == "stub" ? aws_subnet.private : {}
  file_system_id  = aws_efs_file_system.journal[0].id
  subnet_id       = each.value.id
  security_groups = [aws_security_group.groups["storage"].id]
}

resource "aws_efs_access_point" "journal" {
  count          = var.provider_mode == "stub" ? 1 : 0
  file_system_id = aws_efs_file_system.journal[0].id
  posix_user {
    uid = 10001
    gid = 10001
  }
  root_directory {
    path = "/gateway-stub"
    creation_info {
      owner_gid   = 10001
      owner_uid   = 10001
      permissions = "0700"
    }
  }
}
