#!/usr/bin/env bash
# Deletes the Kinesis stream to stop the hourly charge.
set -e
STREAM="${KINESIS_STREAM:-airline-events}"
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
aws kinesis delete-stream --stream-name "$STREAM" --enforce-consumer-deletion
echo "stream $STREAM deleted"
