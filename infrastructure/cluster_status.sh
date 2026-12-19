#!/usr/bin/env bash
set -euo pipefail

echo "AWS identity:"
aws sts get-caller-identity

echo
echo "Spark installation:"
spark-submit --version

echo
echo "Master service:"
systemctl status spark-master --no-pager || true

echo
echo "Spark master JSON:"
curl --fail --silent --show-error http://127.0.0.1:8080/json/ || true
echo

echo "Tagged workers:"
aws ec2 describe-instances \
  --filters \
    'Name=tag:Project,Values=FAERS-Portfolio' \
    'Name=tag:Role,Values=Worker' \
    'Name=instance-state-name,Values=pending,running,stopping,stopped' \
  --query 'Reservations[].Instances[].{ID:InstanceId,State:State.Name,PrivateIP:PrivateIpAddress,Type:InstanceType}' \
  --output table

