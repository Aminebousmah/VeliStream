output "kafka_bootstrap_servers" {
  description = "Kafka endpoint of the namespace."
  value       = "${azurerm_eventhub_namespace.main.name}.servicebus.windows.net:9093"
}

output "lakehouse_root" {
  description = "Value of --root for lakehouse/stream.py."
  value       = "abfss://${azurerm_storage_container.lakehouse.name}@${azurerm_storage_account.lake.name}.dfs.core.windows.net"
}
