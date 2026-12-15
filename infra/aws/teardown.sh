#!/usr/bin/env bash
set -euo pipefail

STATE_FILE="$(dirname "$0")/aws-bench-state.env"
if [[ ! -f "$STATE_FILE" ]]; then
  echo "State file not found: $STATE_FILE"
  exit 1
fi
# shellcheck disable=SC1090
source "$STATE_FILE"

echo "=== [1/4] Terminating EC2 instances ($APP_ID, $MOCK_ID, $LOAD_ID) ==="
aws ec2 terminate-instances --region "$AWS_REGION" --instance-ids "$APP_ID" "$MOCK_ID" "$LOAD_ID" >/dev/null

echo "=== [2/4] Deleting RDS instance ($RDS_ID) without final snapshot ==="
aws rds delete-db-instance --region "$AWS_REGION" \
  --db-instance-identifier "$RDS_ID" \
  --skip-final-snapshot \
  --delete-automated-backups >/dev/null || true

echo "=== [3/4] Waiting for EC2 termination and deleting Security Group ($SG_ID) ==="
aws ec2 wait instance-terminated --region "$AWS_REGION" --instance-ids "$APP_ID" "$MOCK_ID" "$LOAD_ID"
aws rds wait db-instance-deleted --region "$AWS_REGION" --db-instance-identifier "$RDS_ID" || true
aws ec2 delete-security-group --region "$AWS_REGION" --group-id "$SG_ID" || true

echo "=== [4/4] Verifying 0 remaining TokenGateBench resources ==="
REMAINING_EC2=$(aws ec2 describe-instances --region "$AWS_REGION" \
  --filters "Name=tag:Project,Values=TokenGateBench" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
  --query 'length(Reservations[].Instances[])' --output text)
echo "Remaining EC2 instances tagged TokenGateBench: $REMAINING_EC2"
rm -f "$STATE_FILE"
echo "=== Teardown complete ==="
