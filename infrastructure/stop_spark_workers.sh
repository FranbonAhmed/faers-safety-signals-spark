#!/usr/bin/env bash
set -euo pipefail

mapfile -t workers < <(
  aws ec2 describe-instances \
    --filters \
      'Name=tag:Project,Values=FAERS-Portfolio' \
      'Name=tag:Role,Values=Worker' \
      'Name=instance-state-name,Values=pending,running' \
    --query 'Reservations[].Instances[].InstanceId' --output text | tr '\t' '\n' | sed '/^$/d'
)

if (( ${#workers[@]} == 0 )); then
  echo "No running FAERS-Portfolio worker instances were found."
  exit 0
fi

echo "Stopping workers: ${workers[*]}"
aws ec2 stop-instances --instance-ids "${workers[@]}"
echo "Workers are stopping. Their EBS volumes continue to incur storage charges."

