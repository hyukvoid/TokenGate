#!/usr/bin/env bash
set -euo pipefail

# TokenGate Phase 5 Short-Term Isolated Benchmark Provisioner (AWS CLI)
# Prerequisites: aws cli v2 configured, KEY_NAME env var set (existing EC2 KeyPair)

AWS_REGION="${AWS_REGION:-ap-northeast-2}"
KEY_NAME="${KEY_NAME:?Set KEY_NAME to your AWS EC2 KeyPair name}"
DB_PASSWORD="${DB_PASSWORD:-TokenGateBench2026!}"
STATE_FILE="$(dirname "$0")/aws-bench-state.env"
TAG="Key=Project,Value=TokenGateBench"

echo "=== [1/4] Resolving Default VPC & Ubuntu 24.04 AMI in ${AWS_REGION} ==="
VPC_ID=$(aws ec2 describe-vpcs --region "$AWS_REGION" --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId' --output text)
AMI_ID=$(aws ec2 describe-images --region "$AWS_REGION" --owners 099720109477 \
  --filters "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*" "Name=state,Values=available" \
  --query 'sort_by(Images, &CreationDate)[-1].ImageId' --output text)

echo "VPC_ID=$VPC_ID | AMI_ID=$AMI_ID"

echo "=== [2/4] Creating Security Group ==="
SG_ID=$(aws ec2 create-security-group --region "$AWS_REGION" \
  --group-name "tokengate-bench-sg-$(date +%s)" \
  --description "TokenGate short-term benchmark SG" \
  --vpc-id "$VPC_ID" --query 'GroupId' --output text)
aws ec2 create-tags --region "$AWS_REGION" --resources "$SG_ID" --tags "$TAG"

MY_IP="$(curl -s https://checkip.amazonaws.com)/32"
aws ec2 authorize-security-group-ingress --region "$AWS_REGION" --group-id "$SG_ID" --protocol tcp --port 22 --cidr "$MY_IP" >/dev/null
aws ec2 authorize-security-group-ingress --region "$AWS_REGION" --group-id "$SG_ID" --protocol -1 --source-group "$SG_ID" >/dev/null

launch_ec2() {
  local name="$1"
  local itype="$2"
  aws ec2 run-instances --region "$AWS_REGION" \
    --image-id "$AMI_ID" \
    --instance-type "$itype" \
    --key-name "$KEY_NAME" \
    --security-group-ids "$SG_ID" \
    --block-device-mappings '[{"DeviceName":"/dev/sda1","Ebs":{"VolumeSize":30,"VolumeType":"gp3","DeleteOnTermination":true}}]' \
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=${name}},{${TAG}}]" \
    --query 'Instances[0].InstanceId' --output text
}

echo "=== [3/4] Launching EC2-App (c7i.xlarge), EC2-Mock (c7i.large), EC2-LoadGen (c7i.xlarge) ==="
APP_ID=$(launch_ec2 "tokengate-app" "c7i.xlarge")
MOCK_ID=$(launch_ec2 "tokengate-mock" "c7i.large")
LOAD_ID=$(launch_ec2 "tokengate-loadgen" "c7i.xlarge")

echo "=== [4/4] Creating RDS MySQL 8.4 (db.t4g.medium, Single-AZ) ==="
RDS_ID="tokengate-bench-mysql-$(date +%s)"
aws rds create-db-instance --region "$AWS_REGION" \
  --db-instance-identifier "$RDS_ID" \
  --db-instance-class db.t4g.medium \
  --engine mysql \
  --engine-version 8.4 \
  --master-username tokengate \
  --master-user-password "$DB_PASSWORD" \
  --db-name tokengate \
  --allocated-storage 20 \
  --storage-type gp3 \
  --no-multi-az \
  --no-publicly-accessible \
  --backup-retention-period 0 \
  --vpc-security-group-ids "$SG_ID" \
  --tags "$TAG" >/dev/null

echo "Waiting for EC2 instances to reach running state..."
aws ec2 wait instance-running --region "$AWS_REGION" --instance-ids "$APP_ID" "$MOCK_ID" "$LOAD_ID"

APP_IP=$(aws ec2 describe-instances --region "$AWS_REGION" --instance-ids "$APP_ID" --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
APP_PRIV=$(aws ec2 describe-instances --region "$AWS_REGION" --instance-ids "$APP_ID" --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)
MOCK_IP=$(aws ec2 describe-instances --region "$AWS_REGION" --instance-ids "$MOCK_ID" --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
MOCK_PRIV=$(aws ec2 describe-instances --region "$AWS_REGION" --instance-ids "$MOCK_ID" --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)
LOAD_IP=$(aws ec2 describe-instances --region "$AWS_REGION" --instance-ids "$LOAD_ID" --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)

cat > "$STATE_FILE" <<EOF
AWS_REGION=${AWS_REGION}
SG_ID=${SG_ID}
APP_ID=${APP_ID}
APP_IP=${APP_IP}
APP_PRIV=${APP_PRIV}
MOCK_ID=${MOCK_ID}
MOCK_IP=${MOCK_IP}
MOCK_PRIV=${MOCK_PRIV}
LOAD_ID=${LOAD_ID}
LOAD_IP=${LOAD_IP}
RDS_ID=${RDS_ID}
EOF

echo "=== Provisioning Initiated. State saved to $STATE_FILE ==="
echo "Wait for RDS endpoint with: aws rds wait db-instance-available --region $AWS_REGION --db-instance-identifier $RDS_ID"
echo "IMPORTANT: Run ./teardown.sh IMMEDIATELY after finishing your benchmark!"
