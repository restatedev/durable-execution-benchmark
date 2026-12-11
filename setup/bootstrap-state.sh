#!/usr/bin/env bash
# Creates the S3 bucket for the Terraform state (versioned, encrypted, private), once.
# Usage: bash setup/bootstrap-state.sh <bucket> [region]
# Tags come from BENCH_TAGS, e.g. BENCH_TAGS='bench=durable-exec,created-by=me' (default bench=durable-exec).
set -euo pipefail
BUCKET="${1:?usage: bootstrap-state.sh <bucket> [region]}"
REGION="${2:-us-east-1}"
TAGS="${BENCH_TAGS:-bench=durable-exec}"

if aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  echo "bucket $BUCKET exists"
else
  if [ "$REGION" = "us-east-1" ]; then
    aws s3api create-bucket --bucket "$BUCKET" --region "$REGION"
  else
    aws s3api create-bucket --bucket "$BUCKET" --region "$REGION" --create-bucket-configuration "LocationConstraint=$REGION"
  fi
fi
aws s3api put-public-access-block --bucket "$BUCKET" \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-versioning --bucket "$BUCKET" --versioning-configuration Status=Enabled
aws s3api put-bucket-encryption --bucket "$BUCKET" \
  --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
tagset="$(echo "$TAGS,bench-system=shared" | tr ',' '\n' | awk -F= 'NF==2 {printf "%s{Key=%s,Value=%s}", (n++ ? "," : ""), $1, $2}')"
aws s3api put-bucket-tagging --bucket "$BUCKET" --tagging "TagSet=[$tagset]"
echo "state bucket $BUCKET ready"
