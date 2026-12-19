#!/usr/bin/env bash
set -euo pipefail

WORKER_COUNT="${WORKER_COUNT:-2}"
WORKER_INSTANCE_TYPE="${WORKER_INSTANCE_TYPE:-t3.large}"
WORKER_VOLUME_GB="${WORKER_VOLUME_GB:-100}"
PROJECT_TAG="FAERS-Portfolio"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ ! "$WORKER_COUNT" =~ ^[0-9]+$ ]] || (( WORKER_COUNT < 2 )); then
  echo "WORKER_COUNT must be an integer of at least 2." >&2
  exit 2
fi

if [[ ! -f "$SCRIPT_DIR/install_spark_node.sh" ]]; then
  echo "Missing $SCRIPT_DIR/install_spark_node.sh" >&2
  exit 2
fi

command -v aws >/dev/null || { echo "AWS CLI is required." >&2; exit 2; }
command -v curl >/dev/null || { echo "curl is required." >&2; exit 2; }

echo "AWS identity used for provisioning:"
aws sts get-caller-identity

token="$(curl --fail --silent --show-error --request PUT \
  --header 'X-aws-ec2-metadata-token-ttl-seconds: 21600' \
  http://169.254.169.254/latest/api/token)"
metadata() {
  curl --fail --silent --show-error \
    --header "X-aws-ec2-metadata-token: $token" \
    "http://169.254.169.254/latest/meta-data/$1"
}

instance_id="$(metadata instance-id)"
private_ip="$(metadata local-ipv4)"
region="$(metadata placement/region)"
master_url="spark://$private_ip:7077"

describe() {
  aws ec2 describe-instances --region "$region" --instance-ids "$instance_id" \
    --query "$1" --output text
}

image_id="$(describe 'Reservations[0].Instances[0].ImageId')"
subnet_id="$(describe 'Reservations[0].Instances[0].SubnetId')"
key_name="$(describe 'Reservations[0].Instances[0].KeyName')"
profile_arn="$(describe 'Reservations[0].Instances[0].IamInstanceProfile.Arn')"
read -r -a security_groups <<<"$(describe 'Reservations[0].Instances[0].SecurityGroups[].GroupId')"

if [[ -z "$image_id" || "$image_id" == "None" || -z "$subnet_id" || "$subnet_id" == "None" ]]; then
  echo "Could not determine the current AMI or subnet." >&2
  exit 2
fi
if (( ${#security_groups[@]} == 0 )); then
  echo "Could not determine the current security group." >&2
  exit 2
fi

echo "Installing Spark on the current instance as master..."
bash "$SCRIPT_DIR/install_spark_node.sh" master

primary_sg="${security_groups[0]}"
echo "Allowing private cluster traffic from security group $primary_sg to itself..."
set +e
sg_output="$(aws ec2 authorize-security-group-ingress --region "$region" \
  --group-id "$primary_sg" --protocol -1 --source-group "$primary_sg" 2>&1)"
sg_status=$?
set -e
if (( sg_status != 0 )) && [[ "$sg_output" != *"InvalidPermission.Duplicate"* ]]; then
  echo "$sg_output" >&2
  exit "$sg_status"
fi

mapfile -t existing_workers < <(
  aws ec2 describe-instances --region "$region" \
    --filters \
      "Name=tag:Project,Values=$PROJECT_TAG" \
      "Name=tag:Role,Values=Worker" \
      "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query 'Reservations[].Instances[].InstanceId' --output text | tr '\t' '\n' | sed '/^$/d'
)

for worker_id in "${existing_workers[@]}"; do
  state="$(aws ec2 describe-instances --region "$region" --instance-ids "$worker_id" \
    --query 'Reservations[0].Instances[0].State.Name' --output text)"
  if [[ "$state" == "stopped" ]]; then
    echo "Starting existing worker $worker_id"
    aws ec2 start-instances --region "$region" --instance-ids "$worker_id" >/dev/null
  fi
done

existing_count="${#existing_workers[@]}"
if (( existing_count > WORKER_COUNT )); then
  echo "Found $existing_count tagged workers, more than requested $WORKER_COUNT." >&2
  echo "No instances were terminated. Review them in the EC2 console." >&2
  exit 2
fi

missing=$((WORKER_COUNT - existing_count))
new_workers=()
if (( missing > 0 )); then
  installer_b64="$(base64 -w 0 "$SCRIPT_DIR/install_spark_node.sh")"
  user_data="$(mktemp)"
  trap 'rm -f "$user_data"' EXIT
  cat >"$user_data" <<EOF
#!/usr/bin/env bash
set -euo pipefail
echo '$installer_b64' | base64 -d >/tmp/install_spark_node.sh
chmod 700 /tmp/install_spark_node.sh
SPARK_WORKER_CORES=2 SPARK_WORKER_MEMORY=5g bash /tmp/install_spark_node.sh worker '$master_url' >/var/log/faers-spark-worker-install.log 2>&1
EOF

  root_device="$(aws ec2 describe-images --region "$region" --image-ids "$image_id" \
    --query 'Images[0].RootDeviceName' --output text)"
  launch=(
    aws ec2 run-instances
    --region "$region"
    --image-id "$image_id"
    --count "$missing"
    --instance-type "$WORKER_INSTANCE_TYPE"
    --subnet-id "$subnet_id"
    --security-group-ids "${security_groups[@]}"
    --associate-public-ip-address
    --user-data "file://$user_data"
    --block-device-mappings "DeviceName=$root_device,Ebs={VolumeSize=$WORKER_VOLUME_GB,VolumeType=gp3,DeleteOnTermination=true}"
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=faers-spark-worker},{Key=Project,Value=$PROJECT_TAG},{Key=Role,Value=Worker}]"
  )
  if [[ -n "$key_name" && "$key_name" != "None" ]]; then
    launch+=(--key-name "$key_name")
  fi
  if [[ -n "$profile_arn" && "$profile_arn" != "None" ]]; then
    profile_name="${profile_arn##*/}"
    launch+=(--iam-instance-profile "Name=$profile_name")
  fi

  echo "Launching $missing worker instance(s)..."
  mapfile -t new_workers < <("${launch[@]}" \
    --query 'Instances[].InstanceId' --output text | tr '\t' '\n')
  aws ec2 wait instance-running --region "$region" --instance-ids "${new_workers[@]}"
fi

all_workers=("${existing_workers[@]}" "${new_workers[@]}")
worker_ids=()
for worker_id in "${all_workers[@]}"; do
  [[ -n "$worker_id" ]] && worker_ids+=("$worker_id")
done

echo
echo "Spark master URL: $master_url"
echo "Worker instance IDs: ${worker_ids[*]}"
echo "Worker installation continues through EC2 user data for several minutes."
echo "Check progress with:"
echo "  curl -s http://127.0.0.1:8080/json/"
echo "  systemctl status spark-master --no-pager"
echo "Forward remote port 8080 in VS Code and open http://localhost:8080."
echo "Do not run the full FAERS job until the UI shows at least $WORKER_COUNT ALIVE workers."

