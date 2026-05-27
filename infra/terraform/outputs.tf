output "kafka_brokers" {
  description = "Kafka broker addresses"
  value       = aws_msk_cluster.kafka.bootstrap_brokers
}

output "kafka_broker_tls" {
  description = "Kafka broker TLS addresses"
  value       = aws_msk_cluster.kafka.bootstrap_brokers_tls
}

output "flink_master_dns" {
  description = "Flink master node public DNS"
  value       = aws_emr_cluster.flink.master_public_dns
}

output "flink_ui_url" {
  description = "Flink Web UI URL"
  value       = "http://${aws_emr_cluster.flink.master_public_dns}:8081"
}

output "opensearch_endpoint" {
  description = "OpenSearch domain endpoint"
  value       = aws_opensearch_domain.analytics.endpoint
}

output "opensearch_dashboard_url" {
  description = "OpenSearch Dashboards URL"
  value       = "https://${aws_opensearch_domain.analytics.endpoint}/_dashboards/"
}

output "dynamodb_orders_table" {
  description = "DynamoDB orders table name"
  value       = aws_dynamodb_table.orders.name
}

output "dynamodb_inventory_table" {
  description = "DynamoDB inventory table name"
  value       = aws_dynamodb_table.inventory.name
}

output "ecs_cluster_name" {
  description = "ECS cluster name"
  value       = aws_ecs_cluster.agents.name
}

output "s3_logs_bucket" {
  description = "S3 bucket for logs"
  value       = aws_s3_bucket.logs.id
}