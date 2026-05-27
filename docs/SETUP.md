# Setup Guide

## Prerequisites

Install:

- Python 3.12+
- Docker Desktop
- Git

Make sure Docker Desktop is running.

## 1. Clone the Repository

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd college-project
```

## 2. Create the Environment File

Copy the example environment file:

```powershell
Copy-Item .env.example .env
```

Open `.env` and add the required configuration values.

**Never commit `.env` or real credentials to GitHub.**

## 3. Create a Python Virtual Environment

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
```

## 4. Install Dependencies

```powershell
pip install -r requirements.txt
```

## 5. Start the Local Infrastructure

From the project root:

```powershell
docker compose up -d
```

Check running containers:

```powershell
docker compose ps
```

## 6. Start the Application

Use the project startup script:

```bash
bash scripts/start.sh
```

Or start individual services manually when developing or debugging.

## 7. Verify the Pipeline

The expected flow is:

```text
Stripe Simulator
      ↓
FastAPI
      ↓
Kafka
      ↓
Flink
      ↓
DynamoDB / OpenSearch
      ↓
Self-Healing Agents
```

Check service logs if an issue occurs:

```powershell
docker compose logs -f
```

## 8. Stop the Environment

```powershell
docker compose down
```

For complete cleanup:

```powershell
docker compose down -v
```

## Development

The project is designed to run locally first and map to AWS services for deployment.

See:

- [Architecture](../ARCHITECTURE.md)
- [Failure Scenarios](FAILURE_SCENARIOS.md)
- [Design Decisions](DESIGN_DECISIONS.md)
- [Deployment](../DEPLOYMENT.md)
