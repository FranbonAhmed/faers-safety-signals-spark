# Spark cluster setup for the current AWS Academy EC2 instance

The verified master candidate is:

- Instance ID: `INSTANCE_ID`
- Private IP: `MASTER_PRIVATE_IP`
- Current type: `t3.large`
- IAM identity: `arn:aws:sts::YOUR_AWS_ACCOUNT_ID:assumed-role/YOUR_ROLE/INSTANCE_ID_ID`
- S3 access: verified for `s3://YOUR_FAERS_INPUT_BUCKET/processed/faers_full/`
- Source coverage visible in S3: partition years 2004–2026

The provisioning script installs Spark 3.5.9 on this instance as the master and launches two `t3.large` workers with 100-GB gp3 root volumes. The workers copy the master's AMI, subnet, security groups, key pair, and IAM instance profile. It tags workers with `Project=FAERS-Portfolio` and will reuse them rather than creating duplicates on a later run.

## 1. Copy the corrected package from Windows to EC2

Download `faers-safety-signals-spark.zip` to the Windows Downloads folder. In Windows PowerShell:

```powershell
scp "C:\Users\PC\Downloads\faers-safety-signals-spark.zip" dats6450-ec2:~/
```

## 2. Unzip on EC2

In the VS Code EC2 terminal:

```bash
sudo apt-get update
```

```bash
sudo apt-get install -y unzip
```

```bash
cd ~
```

```bash
unzip -o faers-safety-signals-spark.zip
```

```bash
cd ~/faers-safety-signals-spark
```

## 3. Review the cost-bearing settings

Defaults:

```text
WORKER_COUNT=2
WORKER_INSTANCE_TYPE=t3.large
WORKER_VOLUME_GB=100
```

The worker instances incur EC2 charges while running, and their EBS volumes incur storage charges until the instances are terminated. AWS Academy charges these against lab credits.

## 4. Provision the cluster

```bash
chmod +x infrastructure/*.sh
```

```bash
bash infrastructure/provision_spark_cluster.sh
```

The script installs Java 17 and Spark 3.5.9, starts the master as a systemd service, permits private communication within the existing security group, and launches only enough workers to reach two tagged workers.

If AWS returns `UnauthorizedOperation`, save the entire error. The AWS Academy LabRole may restrict instance launching, security-group changes, or passing the instance profile. Do not repeatedly rerun the script until the failed permission is identified.

## 5. Monitor installation

Workers need several minutes to install Java and Spark through EC2 user data. Check status:

```bash
bash infrastructure/cluster_status.sh
```

Repeat after a few minutes. The master JSON or UI should show two workers in the `ALIVE` state.

In VS Code, open the **Ports** panel, forward remote port `8080`, and open `http://localhost:8080` in the Windows browser. Do not add a public port-8080 security-group rule.

## 6. Run the smoke test

The master private IP is currently `MASTER_PRIVATE_IP`, so run:

```bash
spark-submit \
  --master spark://MASTER_PRIVATE_IP:7077 \
  infrastructure/spark_smoke_test.py
```

Success requires:

- Spark version printed;
- more than one executor/driver endpoint;
- the 10-million-row distributed calculation passes;
- five FAERS rows from the 2004 Parquet partition are displayed;
- `S3A Parquet read passed` is printed.

## 7. Set the project master URL

```bash
export SPARK_MASTER=spark://MASTER_PRIVATE_IP:7077
```

Then run the inventory only:

```bash
bash scripts/run_foundation.sh
```

## 8. Stop workers when finished

Do this only after Spark jobs finish:

```bash
bash infrastructure/stop_spark_workers.sh
```

This stops the tagged workers and preserves their EBS volumes. The master is not stopped by the script because it is also the development instance used for other assignments.

