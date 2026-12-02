#!/usr/bin/env bash
# Creates the minimal Kinesis stream (provisioned, 1 shard, default 24 h retention). It is billed per hour: delete it when you stop working.
set -e
STREAM="${KINESIS_STREAM:-airline-events}"
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
aws kinesis create-stream --stream-name "$STREAM" --shard-count 1 --stream-mode-details StreamMode=PROVISIONED
aws kinesis wait stream-exists --stream-name "$STREAM"
aws kinesis describe-stream-summary --stream-name "$STREAM" --query 'StreamDescriptionSummary.[StreamStatus,OpenShardCount,RetentionPeriodHours]'
