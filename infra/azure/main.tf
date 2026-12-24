# VéliStream on Azure: Event Hubs speaks the Kafka protocol, so the producer does not change.

terraform {
  required_version = ">= 1.6"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
}

locals {
  tags = { project = "velistream" }
  # Same names, partitions and retention as docker-compose.yml
  topics = {
    "velib.station_status" = { partitions = 3, retention_hours = 48 }
    "velib.dlq"            = { partitions = 1, retention_hours = 168 }
  }
}

resource "azurerm_resource_group" "main" {
  name     = "rg-velistream-${var.environment}"
  location = var.location
  tags     = local.tags
}

# --- Broker -----------------------------------------------------------------

resource "azurerm_eventhub_namespace" "main" {
  name                = "evhns-velistream-${var.suffix}"
  location             = azurerm_resource_group.main.location
  resource_group_name  = azurerm_resource_group.main.name
  sku                  = "Standard" # the first tier with the Kafka endpoint
  capacity             = 1
  minimum_tls_version  = "1.2"
  tags                 = local.tags
}

resource "azurerm_eventhub" "topics" {
  for_each        = local.topics
  name            = each.key
  namespace_id    = azurerm_eventhub_namespace.main.id
  partition_count = each.value.partitions

  retention_description {
    cleanup_policy          = "Delete"
    retention_time_in_hours = each.value.retention_hours
  }
}

# The producer may only send. It can neither read nor manage.
resource "azurerm_eventhub_namespace_authorization_rule" "producer" {
  name                = "producer"
  namespace_name      = azurerm_eventhub_namespace.main.name
  resource_group_name = azurerm_resource_group.main.name
  send                = true
  listen              = false
  manage              = false
}

# --- Lakehouse storage ------------------------------------------------------

resource "azurerm_storage_account" "lake" {
  name                            = "stvelistream${var.suffix}"
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_tier                    = "Standard"
  account_replication_type        = "ZRS"
  is_hns_enabled                  = true # Data Lake Gen2: atomic renames, needed by Delta
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = var.storage_keys_enabled
  tags                            = local.tags
}

resource "azurerm_storage_container" "lakehouse" {
  name                  = "lakehouse"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# --- Spark ------------------------------------------------------------------

resource "azurerm_databricks_workspace" "main" {
  name                = "dbw-velistream-${var.environment}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "premium"
  tags                = local.tags
}

resource "azurerm_databricks_access_connector" "lake" {
  name                = "dbac-velistream-${var.environment}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = local.tags

  identity {
    type = "SystemAssigned"
  }
}

resource "azurerm_role_assignment" "spark_writes_the_lake" {
  scope                = azurerm_storage_container.lakehouse.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.lake.identity[0].principal_id
}

# --- Producer ---------------------------------------------------------------

resource "azurerm_log_analytics_workspace" "main" {
  name                = "log-velistream-${var.environment}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "PerGB2018"
  retention_in_days   = 30
  tags                = local.tags
}

resource "azurerm_container_app_environment" "main" {
  name                       = "cae-velistream-${var.environment}"
  location                   = azurerm_resource_group.main.location
  resource_group_name        = azurerm_resource_group.main.name
  log_analytics_workspace_id = azurerm_log_analytics_workspace.main.id
  tags                       = local.tags
}

resource "azurerm_container_app" "producer" {
  name                         = "ca-producer"
  container_app_environment_id = azurerm_container_app_environment.main.id
  resource_group_name          = azurerm_resource_group.main.name
  revision_mode                = "Single"
  tags                         = local.tags

  secret {
    name  = "kafka-password"
    value = azurerm_eventhub_namespace_authorization_rule.producer.primary_connection_string
  }

  template {
    # Exactly one: two producers would call the open data feed twice a minute
    min_replicas = 1
    max_replicas = 1

    container {
      name    = "producer"
      image   = var.image
      cpu     = 0.25
      memory  = "0.5Gi"
      command = ["uv", "run", "--no-dev", "python", "-m", "producer", "--interval", "60"]

      env {
        name  = "KAFKA_BOOTSTRAP_SERVERS"
        value = "${azurerm_eventhub_namespace.main.name}.servicebus.windows.net:9093"
      }
      env {
        name  = "KAFKA_COMPRESSION"
        value = "none"
      }
      env {
        name        = "KAFKA_SASL_PASSWORD"
        secret_name = "kafka-password"
      }
    }
  }
}
