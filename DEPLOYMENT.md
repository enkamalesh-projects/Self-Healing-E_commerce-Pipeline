# Deployment Guide

## Deployment Strategy

The project follows a **local-first, AWS-ready** architecture.

Development and failure testing can be performed locally with Docker, while the same application components are designed to map to managed AWS services.

## Local Deployment

Start the complete local infrastructure from the project root:

```powershell
docker compose up -d
```

Check the services:

```powershell
docker compose ps
```

Stop the environment:

```powershell
docker compose down
```

See [`docs/SETUP.md`](docs/SETUP.md) for the complete local setup process.

## AWS Target Architecture

|Local Component|AWS Target|
|-|-|
|Kafka|Amazon MSK|
|Flink|Flink on Amazon EMR|
|Python Agents|Amazon ECS Fargate|
|DynamoDB Local|Amazon DynamoDB|
|MinIO|Amazon S3|
|OpenSearch|Amazon OpenSearch Service|
|LocalStack SES|Amazon SES|
|LocalStack SNS|Amazon SNS|

## Configuration

Deployment-specific values should be provided through environment variables.

Keep secrets out of Git:

```text
.env
```

Use:

```text
.env.example
```

as the template for required configuration.

## AWS Deployment Status



AWS infrastructure is provisioned using \*\*Terraform\*\* and controlled through `scripts/deploy.sh`.



\### Prerequisites



Install and configure:



\* AWS CLI

\* Terraform

\* An AWS account

\* An EC2 Key Pair in the selected AWS region



Configure your own AWS credentials:



```bash

aws configure

```



Verify:



```bash

aws sts get-caller-identity

```



\### Deploy



Preview the infrastructure without creating resources:



```bash

./scripts/deploy.sh plan

```



Deploy the AWS infrastructure:



```bash

./scripts/deploy.sh apply

```



The script verifies AWS credentials, initializes Terraform, requests the required EC2 Key Pair, and asks for confirmation before creating resources.



\### Destroy



After the deployment/demo is complete:



```bash

./scripts/deploy.sh destroy

```



This removes the Terraform-managed AWS infrastructure.



\### Infrastructure



Terraform provisions the core AWS environment including:



\* Amazon VPC

\* Amazon MSK

\* Apache Flink on Amazon EMR

\* Amazon ECS

\* DynamoDB

\* Amazon S3

\* Amazon OpenSearch Service

\* IAM and CloudWatch resources



\*\*AWS credentials are never stored in the repository. Each user deploys the infrastructure using their own AWS account and credentials.\*\*

.

## Production Considerations

Before production deployment, the following should be configured:

* IAM roles with least-privilege permissions
* Secrets Manager or Parameter Store for secrets
* VPC and security groups
* CloudWatch monitoring and logging
* Kafka/Flink scaling policies
* DynamoDB capacity configuration
* OpenSearch access controls
* Backup and disaster-recovery strategy

For the system architecture, see [`ARCHITECTURE.md`](ARCHITECTURE.md).

