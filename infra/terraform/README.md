\# AWS Deployment with Terraform



Deploy the Self-Healing E-Commerce Streaming Platform to AWS using Terraform.



\## Prerequisites



\- AWS CLI v2 installed and configured

\- Terraform v1.0+ installed

\- Valid AWS credentials with admin permissions

\- EC2 Key Pair created in your AWS region (for EMR access)



\## Quick Start



\### 1. Initialize Terraform



```bash

cd infra/terraform

terraform init

```



\### 2. Review the plan



```bash

terraform plan -var="key\_name=YOUR\_EC2\_KEYPAIR"

```



Replace `YOUR\_EC2\_KEYPAIR` with your actual EC2 key pair name.



\### 3. Deploy to AWS



```bash

terraform apply -var="key\_name=YOUR\_EC2\_KEYPAIR"

```



Confirm with `yes` when prompted.



\*\*Deployment time:\*\* 15-20 minutes



\### 4. Get Endpoints



Terraform will output:

\- Kafka broker addresses

\- Flink Web UI URL

\- OpenSearch endpoint

\- DynamoDB table names



\### 5. Update Environment



Set these environment variables in your local `.env`:



```bash

export KAFKA\_BROKER=<kafka\_brokers\_from\_output>

export FLINK\_REST\_URL=<flink\_ui\_url\_from\_output>

export OPENSEARCH\_ENDPOINT=<opensearch\_endpoint\_from\_output>

```



\## Deployed Resources



| Resource | Type | Purpose |

|----------|------|---------|

| Kafka | Amazon MSK | 3-node cluster, m5.large instances |

| Flink | EMR Cluster | 1 master + 2 core (Spot), m5.xlarge |

| Agents | ECS Cluster | Ready for agent task definitions |

| DynamoDB | Tables | orders + inventory |

| OpenSearch | Domain | Analytics + dashboards |

| VPC | Network | Isolated network, 2 public + 2 private subnets |

| S3 | Bucket | EMR logs and artifacts |



\## Cost Estimation



| Service | Hourly Cost |

|---------|---|

| MSK (3 nodes) | \~$1.50 |

| EMR (1 master + 2 Spot) | \~$0.90 |

| DynamoDB (on-demand) | \~$0.10 |

| OpenSearch | \~$0.30 |

| \*\*Total\*\* | \*\*\~$2.80/hour\*\* |



\*\*Strategy:\*\* Spin up → Demo (1 hour) → Destroy → Total cost: \~$3



\## Cleanup (IMPORTANT — Saves Money)



Destroy all resources:



```bash

terraform destroy -var="key\_name=YOUR\_EC2\_KEYPAIR"

```



Confirm with `yes` when prompted.



\*\*Always destroy when done testing.\*\* AWS charges by the hour.



\## Troubleshooting



\### EMR cluster is stuck "WAITING"



\- Check EMR console in AWS

\- SSH to master node and check logs

\- May take 10+ minutes to fully initialize



\### Kafka bootstrap not working



\- Wait 5+ minutes after Terraform completes

\- MSK takes time to become reachable

\- Use `aws msk describe-cluster` to check status



\### Can't connect to Flink UI



\- Wait 5+ minutes for EMR master to be ready

\- Check security group allows inbound on port 8081

\- Try from bastion host inside VPC



\## Next Steps



1\. Update `src/shared/core/config.py` with Terraform outputs

2\. Deploy agent Docker images to ECR

3\. Create ECS task definitions for agents

4\. Update consumer applications for AWS (SES/SNS endpoints)



\## Variables



\### key\_name (Required)



EC2 Key Pair name for EMR cluster access.



```bash

terraform apply -var="key\_name=my-keypair"

```



\### aws\_region (Optional)



AWS region. Default: us-east-1



```bash

terraform apply -var="aws\_region=eu-west-1"

```



\### environment (Optional)



Environment name for tags. Default: dev



```bash

terraform apply -var="environment=prod"

```



\## Manual Steps (After Terraform)



These resources are ready but need manual configuration:



\### 1. ECR (Elastic Container Registry)



Push agent images:



```bash

aws ecr create-repository --repository-name self-healing-agent

docker build -t self-healing-agent:latest .

docker tag self-healing-agent:latest <ACCOUNT>.dkr.ecr.us-east-1.amazonaws.com/self-healing-agent:latest

docker push <ACCOUNT>.dkr.ecr.us-east-1.amazonaws.com/self-healing-agent:latest

```



\### 2. ECS Task Definitions



Create task definitions for each agent in ECS console.



\### 3. Lambda + API Gateway



Deploy FastAPI to Lambda (wrap with Mangum) or ALB.



\## References



\- \[Terraform AWS Provider](https://registry.terraform.io/providers/hashicorp/aws/latest)

\- \[AWS MSK](https://docs.aws.amazon.com/msk/)

\- \[AWS EMR](https://docs.aws.amazon.com/emr/)

\- \[AWS ECS](https://docs.aws.amazon.com/ecs/)

