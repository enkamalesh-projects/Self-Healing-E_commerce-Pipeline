terraform {
  required_version = ">= 1.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Environment = var.environment
      Project     = "self-healing-ecommerce"
      Terraform   = "true"
    }
  }
}

# VPC
resource "aws_vpc" "main" {
  cidr_block           = "10.0.0.0/16"
  enable_dns_hostnames = true
  enable_dns_support   = true

  tags = {
    Name = "self-healing-vpc"
  }
}

# Subnets
resource "aws_subnet" "public" {
  count                   = 2
  vpc_id                  = aws_vpc.main.id
  cidr_block              = "10.0.${count.index + 1}.0/24"
  availability_zone       = data.aws_availability_zones.available.names[count.index]
  map_public_ip_on_launch = true

  tags = {
    Name = "public-subnet-${count.index + 1}"
  }
}

resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  cidr_block        = "10.0.${count.index + 10}.0/24"
  availability_zone = data.aws_availability_zones.available.names[count.index]

  tags = {
    Name = "private-subnet-${count.index + 1}"
  }
}

data "aws_availability_zones" "available" {
  state = "available"
}

# Internet Gateway
resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name = "self-healing-igw"
  }
}

# Route Table
resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block      = "0.0.0.0/0"
    gateway_id      = aws_internet_gateway.main.id
  }

  tags = {
    Name = "public-route-table"
  }
}

resource "aws_route_table_association" "public" {
  count          = 2
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

# Security Groups
resource "aws_security_group" "kafka" {
  name        = "self-healing-kafka-sg"
  description = "Security group for Kafka broker"
  vpc_id      = aws_vpc.main.id

  ingress {
    from_port   = 9092
    to_port     = 9092
    protocol    = "tcp"
    cidr_blocks = ["10.0.0.0/16"]
  }

  ingress {
    from_port   = 9094
    to_port     = 9094
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "kafka-sg"
  }
}

resource "aws_security_group" "flink" {
  name        = "self-healing-flink-sg"
  description = "Security group for Flink cluster"
  vpc_id      = aws_vpc.main.id

  ingress {
    from_port   = 8081
    to_port     = 8081
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    from_port   = 6123
    to_port     = 6123
    protocol    = "tcp"
    cidr_blocks = ["10.0.0.0/16"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "flink-sg"
  }
}

resource "aws_security_group" "ecs" {
  name        = "self-healing-ecs-sg"
  description = "Security group for ECS agents"
  vpc_id      = aws_vpc.main.id

  ingress {
    from_port   = 0
    to_port     = 65535
    protocol    = "tcp"
    cidr_blocks = ["10.0.0.0/16"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "ecs-sg"
  }
}

# Amazon MSK Kafka Cluster
resource "aws_msk_cluster" "kafka" {
  cluster_name           = "self-healing-kafka"
  kafka_version          = "3.7.0"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = "kafka.m5.large"
    client_subnets  = aws_subnet.private[*].id
    security_groups = [aws_security_group.kafka.id]

    storage_info {
      ebs_storage_info {
        volume_size = 100
      }
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  tags = {
    Name = "self-healing-kafka"
  }
}

# EMR Cluster for Flink
resource "aws_emr_cluster" "flink" {
  name          = "self-healing-flink"
  release_label = "emr-7.0.0"
  applications {
    name = "Flink"
  }

  log_uri = "s3://${aws_s3_bucket.logs.id}/emr-logs/"

  master_instance_group {
    instance_count = 1
    instance_type  = "m5.xlarge"
    market_type    = "ON_DEMAND"
  }

  core_instance_group {
    instance_count = 2
    instance_type  = "m5.xlarge"
    market_type    = "SPOT"
    bid_price      = "0.30"
  }

  ec2_attributes {
    instance_profile                  = aws_iam_instance_profile.emr.arn
    key_name                          = var.key_name
    subnet_id                         = aws_subnet.private[0].id
    emr_managed_master_security_group = aws_security_group.flink.id
    emr_managed_slave_security_group  = aws_security_group.flink.id
  }

  service_role = aws_iam_role.emr_service.arn

  tags = {
    Name = "self-healing-flink"
  }
}

# S3 Bucket for Logs
resource "aws_s3_bucket" "logs" {
  bucket = "self-healing-logs-${data.aws_caller_identity.current.account_id}"

  tags = {
    Name = "self-healing-logs"
  }
}

resource "aws_s3_bucket_versioning" "logs" {
  bucket = aws_s3_bucket.logs.id

  versioning_configuration {
    status = "Enabled"
  }
}

# DynamoDB Tables
resource "aws_dynamodb_table" "orders" {
  name           = "orders"
  billing_mode   = "PAY_PER_REQUEST"
  hash_key       = "order_id"

  attribute {
    name = "order_id"
    type = "S"
  }

  tags = {
    Name = "orders-table"
  }
}

resource "aws_dynamodb_table" "inventory" {
  name           = "inventory"
  billing_mode   = "PAY_PER_REQUEST"
  hash_key       = "product_id"

  attribute {
    name = "product_id"
    type = "S"
  }

  tags = {
    Name = "inventory-table"
  }
}

# OpenSearch Domain
resource "aws_opensearch_domain" "analytics" {
  domain_name            = "self-healing-analytics"
  engine_version         = "OpenSearch_2.11"
  instance_type          = "t3.small.opensearch"
  instance_count         = 1
  ebs_enabled            = true
  ebs_volume_size        = 100

  encrypt_at_rest {
    enabled = true
  }

  node_to_node_encryption {
    enabled = true
  }

  domain_endpoint_options {
    enforce_https       = true
    tls_security_policy = "Policy-Min-TLS-1-2-2019-07"
  }

  access_policies = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          AWS = "*"
        }
        Action   = "es:*"
        Resource = "*"
      }
    ]
  })

  tags = {
    Name = "self-healing-opensearch"
  }
}

# ECS Cluster
resource "aws_ecs_cluster" "agents" {
  name = "self-healing-agents"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }

  tags = {
    Name = "self-healing-agents"
  }
}

# CloudWatch Log Group for ECS
resource "aws_cloudwatch_log_group" "ecs" {
  name              = "/ecs/self-healing-agents"
  retention_in_days = 7

  tags = {
    Name = "self-healing-ecs-logs"
  }
}

# IAM Roles for EMR
resource "aws_iam_role" "emr_service" {
  name = "self-healing-emr-service-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "elasticmapreduce.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "emr_service" {
  role       = aws_iam_role.emr_service.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceRole"
}

resource "aws_iam_role" "emr_ec2" {
  name = "self-healing-emr-ec2-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "ec2.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "emr_ec2" {
  role       = aws_iam_role.emr_ec2.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceforEC2Role"
}

resource "aws_iam_instance_profile" "emr" {
  name = "self-healing-emr-instance-profile"
  role = aws_iam_role.emr_ec2.name
}

# Data source for current AWS account
data "aws_caller_identity" "current" {}