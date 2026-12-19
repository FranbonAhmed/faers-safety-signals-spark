#!/usr/bin/env bash
set -euo pipefail

ROLE="${1:-}"
MASTER_URL="${2:-}"

if [[ "$ROLE" != "master" && "$ROLE" != "worker" ]]; then
  echo "Usage: $0 master | $0 worker spark://MASTER_PRIVATE_IP:7077" >&2
  exit 2
fi

if [[ "$ROLE" == "worker" && -z "$MASTER_URL" ]]; then
  echo "A worker requires the Spark master URL." >&2
  exit 2
fi

SPARK_VERSION="${SPARK_VERSION:-3.5.9}"
SPARK_ARCHIVE="spark-${SPARK_VERSION}-bin-hadoop3.tgz"
SPARK_URL="https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/${SPARK_ARCHIVE}"
SPARK_DIR="/opt/spark-${SPARK_VERSION}-bin-hadoop3"
SPARK_HOME="/opt/spark"
SPARK_USER="${SPARK_USER:-ubuntu}"
HADOOP_AWS_VERSION="${HADOOP_AWS_VERSION:-3.3.4}"

if [[ "$(uname -m)" != "x86_64" ]]; then
  echo "This setup currently expects an x86_64 EC2 AMI." >&2
  exit 2
fi

export DEBIAN_FRONTEND=noninteractive
sudo apt-get update
sudo apt-get install -y openjdk-17-jre-headless python3 python3-venv curl ca-certificates

if [[ ! -d "$SPARK_DIR" ]]; then
  temp_dir="$(mktemp -d)"
  trap 'rm -rf "$temp_dir"' EXIT
  curl --fail --location --retry 5 --output "$temp_dir/$SPARK_ARCHIVE" "$SPARK_URL"
  curl --fail --location --retry 5 --output "$temp_dir/$SPARK_ARCHIVE.sha512" "$SPARK_URL.sha512"
  (
    cd "$temp_dir"
    sha512sum --check "$SPARK_ARCHIVE.sha512"
  )
  sudo tar -xzf "$temp_dir/$SPARK_ARCHIVE" -C /opt
fi

sudo ln -sfn "$SPARK_DIR" "$SPARK_HOME"
sudo chown -R "$SPARK_USER:$SPARK_USER" "$SPARK_DIR"

java_home="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"

sudo tee /etc/profile.d/spark.sh >/dev/null <<EOF
export JAVA_HOME=$java_home
export SPARK_HOME=$SPARK_HOME
export PYSPARK_PYTHON=/usr/bin/python3
export PATH=\$SPARK_HOME/bin:\$SPARK_HOME/sbin:\$PATH
EOF

sudo ln -sfn "$SPARK_HOME/bin/spark-submit" /usr/local/bin/spark-submit
sudo ln -sfn "$SPARK_HOME/bin/pyspark" /usr/local/bin/pyspark
sudo ln -sfn "$SPARK_HOME/bin/spark-shell" /usr/local/bin/spark-shell

sudo tee "$SPARK_HOME/conf/spark-defaults.conf" >/dev/null <<EOF
spark.serializer                         org.apache.spark.serializer.KryoSerializer
spark.sql.adaptive.enabled               true
spark.sql.adaptive.coalescePartitions.enabled true
spark.jars.packages                      org.apache.hadoop:hadoop-aws:${HADOOP_AWS_VERSION}
spark.hadoop.fs.s3a.impl                 org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.endpoint.region      us-east-1
spark.hadoop.fs.s3a.path.style.access    false
spark.eventLog.enabled                   false
spark.driver.memory                      4g
spark.executor.memory                    4g
spark.executor.cores                     2
EOF

sudo tee "$SPARK_HOME/conf/spark-env.sh" >/dev/null <<EOF
export JAVA_HOME=$java_home
export PYSPARK_PYTHON=/usr/bin/python3
export SPARK_LOCAL_DIRS=/tmp/spark-local
EOF
sudo chmod 755 "$SPARK_HOME/conf/spark-env.sh"
sudo mkdir -p /tmp/spark-local
sudo chown "$SPARK_USER:$SPARK_USER" /tmp/spark-local

token="$(curl --fail --silent --show-error --request PUT \
  --header 'X-aws-ec2-metadata-token-ttl-seconds: 21600' \
  http://169.254.169.254/latest/api/token)"
private_ip="$(curl --fail --silent --show-error \
  --header "X-aws-ec2-metadata-token: $token" \
  http://169.254.169.254/latest/meta-data/local-ipv4)"

if [[ "$ROLE" == "master" ]]; then
  sudo tee -a "$SPARK_HOME/conf/spark-defaults.conf" >/dev/null <<EOF
spark.driver.host                        $private_ip
spark.driver.bindAddress                 0.0.0.0
EOF
  sudo tee /etc/systemd/system/spark-master.service >/dev/null <<EOF
[Unit]
Description=Apache Spark standalone master
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=$SPARK_USER
Environment=JAVA_HOME=$java_home
Environment=SPARK_HOME=$SPARK_HOME
Environment=PYSPARK_PYTHON=/usr/bin/python3
ExecStart=$SPARK_HOME/bin/spark-class org.apache.spark.deploy.master.Master --host $private_ip --port 7077 --webui-port 8080
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
  sudo systemctl daemon-reload
  sudo systemctl enable --now spark-master
  echo "Spark master installed at spark://$private_ip:7077"
  echo "Master UI on the EC2 private network: http://$private_ip:8080"
else
  worker_cores="${SPARK_WORKER_CORES:-2}"
  worker_memory="${SPARK_WORKER_MEMORY:-5g}"
  sudo tee /etc/systemd/system/spark-worker.service >/dev/null <<EOF
[Unit]
Description=Apache Spark standalone worker
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=$SPARK_USER
Environment=JAVA_HOME=$java_home
Environment=SPARK_HOME=$SPARK_HOME
Environment=PYSPARK_PYTHON=/usr/bin/python3
ExecStart=$SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker $MASTER_URL --host $private_ip --webui-port 8081 --cores $worker_cores --memory $worker_memory
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
  sudo systemctl daemon-reload
  sudo systemctl enable --now spark-worker
  echo "Spark worker installed and pointed to $MASTER_URL"
fi

source /etc/profile.d/spark.sh
spark-submit --version

