#!/usr/bin/env bash
# Creates bucket, Glue database and Athena workgroup (1 GB per-query limit). Run in CloudShell: bash scripts/create_infra.sh
set -u
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
BUCKET="${BUCKET:-airline-p3-$ACCOUNT}"
WG="${ATHENA_WORKGROUP:-airline-wg}"
DB="${ATHENA_DATABASE:-airline_star}"
aws s3api create-bucket --bucket "$BUCKET" || echo 'bucket not created (exists or error above)'
aws glue create-database --database-input "Name=$DB" || echo 'database not created (exists or error above)'
# Enforcement must stay false: CTAS with external_location is rejected by workgroups that enforce a central output location.
aws athena create-work-group --name "$WG" --configuration "ResultConfiguration={OutputLocation=s3://$BUCKET/athena-results/},EnforceWorkGroupConfiguration=false,BytesScannedCutoffPerQuery=1000000000" || echo 'workgroup not created (exists or error above)'
echo "bucket=$BUCKET workgroup=$WG database=$DB"
