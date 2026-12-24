variable "subscription_id" {
  description = "Azure subscription that receives the resources."
  type        = string
}

variable "suffix" {
  description = "Short suffix that makes the global names unique."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{3,10}$", var.suffix))
    error_message = "Use 3 to 10 lowercase letters or digits."
  }
}

variable "environment" {
  description = "Environment name, used in the resource names."
  type        = string
  default     = "dev"
}

variable "location" {
  description = "Azure region. Paris by default."
  type        = string
  default     = "francecentral"
}

variable "image" {
  description = "Container image of the producer, e.g. ghcr.io/owner/velistream:1.0."
  type        = string
}

variable "storage_keys_enabled" {
  description = "Terraform needs the account keys to create the container. Turn off afterwards."
  type        = bool
  default     = true
}
