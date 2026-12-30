variable "region" {
  type    = string
  default = "us-east-1"
}

variable "name" {
  type    = string
  default = "jobrunner"
}

variable "admin_cidrs" {
  type        = list(string)
  description = "Addresses that may reach the Kubernetes API, such as [\"203.0.113.7/32\"]."
  validation {
    condition     = length(var.admin_cidrs) > 0 && alltrue([for c in var.admin_cidrs : can(cidrnetmask(c)) && !endswith(c, "/0")])
    error_message = "List at least one IPv4 range, and not the whole internet."
  }
}

variable "budget_email" {
  type        = string
  description = "Gets an email when spending nears the budget."
}

variable "budget_usd" {
  type    = number
  default = 20
}

variable "kubernetes_version" {
  type    = string
  default = "1.37"
}

variable "node_types" {
  type        = list(string)
  description = "x86 instance types; several make it easier to get spot capacity."
  default     = ["t3.medium", "t3a.medium"]
}

variable "node_count" {
  type    = number
  default = 2
}
