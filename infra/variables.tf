variable "name" {
  type = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,19}$", var.name))
    error_message = "Use 3–20 lowercase letters, digits, or hyphens beginning with a letter."
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "provider_mode" {
  type    = string
  default = "stub"
  validation {
    condition     = contains(["stub", "bedrock"], var.provider_mode)
    error_message = "Choose stub or bedrock."
  }
}

variable "image" {
  type = string
  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.image))
    error_message = "Provide an immutable ECR image digest."
  }
}

variable "adot_image" {
  type = string
  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.adot_image))
    error_message = "Provide a digest-pinned ADOT collector image."
  }
}

variable "certificate_arn" {
  type = string
}

variable "ingress_cidrs" {
  type = set(string)
  validation {
    condition     = length(var.ingress_cidrs) > 0 && alltrue([for cidr in var.ingress_cidrs : can(cidrnetmask(cidr))])
    error_message = "Supply one or more IPv4 ingress ranges for approved clients."
  }
}

variable "jwt_issuer" {
  type = string
}

variable "jwt_audience" {
  type = string
}

variable "jwks_url" {
  type = string
  validation {
    condition     = startswith(var.jwks_url, "https://")
    error_message = "JWKS must use HTTPS."
  }
}

variable "price_card_json" {
  type = string
  validation {
    condition     = can(jsondecode(var.price_card_json).version)
    error_message = "Provide an immutable, dated price card."
  }
}

variable "routing_json" {
  type = string
  validation {
    condition     = can(jsondecode(var.routing_json).tenants)
    error_message = "Provide the cell's reviewed disjoint grant manifest."
  }
}

variable "stub_secret_arn" {
  type    = string
  default = ""
}

variable "secret_kms_key_arn" {
  type    = string
  default = ""
}

variable "allow_scripted_stub_faults" {
  type    = bool
  default = false
}

variable "allow_live_bedrock" {
  type    = bool
  default = false
}

variable "gateway_count" {
  type    = number
  default = 2
  validation {
    condition     = var.gateway_count >= 0 && var.gateway_count <= 32 && floor(var.gateway_count) == var.gateway_count
    error_message = "The demo permits between 0 and 32 gateway tasks per cell."
  }
}

variable "reconciler_count" {
  type    = number
  default = 1
}

variable "runtime_architecture" {
  type    = string
  default = "ARM64"
  validation {
    condition     = contains(["ARM64", "X86_64"], var.runtime_architecture)
    error_message = "Choose ARM64 or X86_64."
  }
}

variable "admissions_disabled" {
  type    = bool
  default = false
}

variable "restore_table_name" {
  type    = string
  default = ""
}

variable "alarm_actions" {
  type    = list(string)
  default = []
}

variable "live_quota_json" {
  type    = string
  default = ""
}

variable "frontier_shards" {
  type    = number
  default = 64
  validation {
    condition     = var.frontier_shards >= 1 && var.frontier_shards <= 4096 && floor(var.frontier_shards) == var.frontier_shards
    error_message = "Use 1 to 4096 frontier shards. Treat the value as immutable after deployment."
  }
}

variable "stub_count" {
  type    = number
  default = 1
}

variable "sandbox_drill_principal_arn" {
  description = "Optional same-account IAM role allowed to assume the Bedrock sandbox task roles from the drill runner."
  type        = string
  default     = ""

  validation {
    condition = var.sandbox_drill_principal_arn == "" || can(regex(
      "^arn:[a-z-]+:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+$",
      var.sandbox_drill_principal_arn
    ))
    error_message = "Set an exact IAM role ARN, or leave sandbox drill trust disabled."
  }
}
