#!/usr/bin/env bash
# Create the aws CLI "default" profile from the S3 variables Onyxia injects in the service,
# when it does not exist yet. Re-run after a service restart if S3 returns ExpiredToken.
set -euo pipefail

if aws configure list --profile default >/dev/null 2>&1 && [ "${FORCE:-0}" != "1" ]; then
  echo "aws profile 'default' already configured"
  exit 0
fi
: "${AWS_ACCESS_KEY_ID:?not set: run inside the Onyxia service}"
mkdir -p ~/.aws
cat > ~/.aws/credentials <<EOF
[default]
aws_access_key_id = $AWS_ACCESS_KEY_ID
aws_secret_access_key = $AWS_SECRET_ACCESS_KEY
aws_session_token = ${AWS_SESSION_TOKEN:-}
EOF
cat > ~/.aws/config <<EOF
[default]
region = ${AWS_DEFAULT_REGION:-us-east-1}
endpoint_url = https://$AWS_S3_ENDPOINT
s3 =
    addressing_style = path
EOF
echo "aws profile 'default' created for endpoint $AWS_S3_ENDPOINT"
