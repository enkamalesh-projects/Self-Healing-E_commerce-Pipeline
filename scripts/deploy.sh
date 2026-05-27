#!/bin/bash
# deploy.sh — Deploy AWS infrastructure via Terraform (cost-controlled)
# Usage: ./scripts/deploy.sh [apply|destroy|plan]

set -e

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$PROJECT_ROOT/.." && pwd)"
TERRAFORM_DIR="$PROJECT_ROOT/infra/terraform"

ACTION="${1:-plan}"

if [ ! -d "$TERRAFORM_DIR" ]; then
  echo "✗ Terraform directory not found at $TERRAFORM_DIR"
  exit 1
fi

cd "$TERRAFORM_DIR"

# Check for required tools
command -v terraform >/dev/null 2>&1 || { echo "✗ Terraform not installed. Install from https://terraform.io"; exit 1; }
command -v aws >/dev/null 2>&1 || { echo "✗ AWS CLI not installed."; exit 1; }

# Verify AWS credentials work
echo "[1/4] Verifying AWS credentials..."
if ! aws sts get-caller-identity >/dev/null 2>&1; then
  echo "✗ AWS credentials invalid or account suspended. Run 'aws configure' and check billing status."
  exit 1
fi
echo "✓ AWS credentials valid"

# Prompt for key pair if not set
if [ -z "$TF_VAR_key_name" ]; then
  read -p "Enter your EC2 Key Pair name: " KEY_NAME
  export TF_VAR_key_name="$KEY_NAME"
fi

echo "[2/4] Initializing Terraform..."
terraform init

case "$ACTION" in
  plan)
    echo "[3/4] Generating plan (no resources created)..."
    terraform plan
    echo ""
    echo "Review the plan above. Run './scripts/deploy.sh apply' to deploy."
    ;;

  apply)
    echo "[3/4] Applying Terraform (this creates real AWS resources and WILL incur cost)..."
    echo ""
    read -p "Type 'yes' to confirm deployment: " CONFIRM
    if [ "$CONFIRM" != "yes" ]; then
      echo "Aborted."
      exit 0
    fi
    terraform apply -auto-approve
    echo "[4/4] Deployment complete."
    echo ""
    echo "=========================================="
    echo "✓ AWS infrastructure is LIVE"
    echo "=========================================="
    terraform output
    echo ""
    echo "⚠ REMEMBER: This is costing money right now."
    echo "  Run './scripts/deploy.sh destroy' when done demoing."
    ;;

  destroy)
    echo "[3/4] Destroying all AWS resources..."
    echo ""
    read -p "Type 'yes' to confirm teardown: " CONFIRM
    if [ "$CONFIRM" != "yes" ]; then
      echo "Aborted."
      exit 0
    fi
    terraform destroy -auto-approve
    echo "[4/4] ✓ All AWS resources destroyed. No further charges."
    ;;

  *)
    echo "Usage: ./scripts/deploy.sh [plan|apply|destroy]"
    echo "  plan    - Preview changes (safe, no cost)"
    echo "  apply   - Deploy to AWS (costs money)"
    echo "  destroy - Tear down everything (stops billing)"
    exit 1
    ;;
esac
