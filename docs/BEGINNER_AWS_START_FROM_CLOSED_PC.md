# Beginner AWS start: from a closed Windows PC to the first FAERS Spark run

This guide assumes the shared bucket is `s3://YOUR_FAERS_INPUT_BUCKET`, the region is `us-east-1`, and the corrected project folder is in the team's GitHub repository or available as a ZIP.

## 1. Understand the four separate pieces

```mermaid
flowchart LR
    A[Windows PC] -->|VS Code Remote-SSH| B[EC2 Spark master]
    B -->|Schedules work| C[Spark worker instances]
    B -->|Reads and writes| D[Shared S3 bucket]
    C -->|Reads and writes| D
```

Closing your PC only closes your control window. A running EC2 instance continues running and charging the account. A Spark job submitted in a normal SSH shell can still receive a hangup when the connection closes, so use `tmux` for long jobs.

S3 access and EC2 access are different permissions. You do not need the bucket owner's AWS account if the shared-bucket policy and your own IAM policy allow the exact IAM role used by your EC2 instance.

## 2. Collect these items before starting

- Your own AWS console or AWS Academy login.
- AWS region: `us-east-1` unless the team confirms another region.
- EC2 master instance name or instance ID.
- The master instance's `.pem` key file, unless using EC2 Instance Connect.
- The Linux username: usually `ubuntu` for Ubuntu or `ec2-user` for Amazon Linux.
- The group GitHub repository URL.
- The IAM role ARN or AWS identity that the bucket owner authorized.
- The names of all Spark master and worker instances.

Never send the `.pem` file, access keys, secret keys, or session token to teammates or commit them to GitHub.

## 3. Start the EC2 cluster in your AWS account

1. Turn on the PC and sign in to the AWS console.
2. Select `N. Virginia (us-east-1)` in the upper-right region menu.
3. Open **EC2 → Instances**.
4. Locate the Spark master and workers.
5. If they are stopped, select the workers and master and choose **Instance state → Start instance**.
6. Wait until every required instance is `Running` and both status checks pass.
7. Select the master and copy its new **Public IPv4 DNS**.

If an instance was stopped and restarted, its public IP and public DNS may change unless it has an Elastic IP. Update the VS Code SSH configuration whenever the DNS changes.

Do not create a new cluster if your account already contains the course cluster. Do not stop a cluster another teammate is using.

## 4. Check the master's network access

Open the master instance's security group. It should allow SSH TCP port 22 from your current public IP. Use **My IP** rather than opening SSH to the whole internet.

For a standalone Spark cluster, the master and workers also need private-network communication on the Spark ports configured by the class setup. Port 7077 is commonly used for the Spark master, and port 8080 is commonly used for its web interface. Keep these ports restricted to the cluster security group or VPC; do not expose them publicly.

## 5. Test SSH from Windows PowerShell

Open PowerShell on the Windows PC. Replace the key path, username, and DNS:

```powershell
ssh -i "C:\Users\YOUR_NAME\Downloads\YOUR_KEY.pem" ubuntu@MASTER_PUBLIC_DNS
```

Use `ec2-user` instead of `ubuntu` for Amazon Linux. Type `yes` only after confirming you selected the correct EC2 instance.

If the connection succeeds, type `exit`. This proves that the key, username, DNS, security group, and SSH service work before introducing VS Code.

If Windows reports an unprotected key, right-click the `.pem` file, open **Properties → Security → Advanced**, disable inheritance, and leave read access only for your Windows account.

## 6. Configure VS Code Remote-SSH

On the Windows PC:

1. Open VS Code.
2. Install the Microsoft **Remote - SSH** extension.
3. Press `Ctrl+Shift+P`.
4. Select **Remote-SSH: Open SSH Configuration File**.
5. Open the file under your Windows user folder, usually `C:\Users\YOUR_NAME\.ssh\config`.
6. Add this block:

```text
Host faers-master
    HostName MASTER_PUBLIC_DNS
    User ubuntu
    IdentityFile C:/Users/YOUR_NAME/Downloads/YOUR_KEY.pem
    IdentitiesOnly yes
```

For Amazon Linux, change `User ubuntu` to `User ec2-user`.

Save the file, press `Ctrl+Shift+P`, choose **Remote-SSH: Connect to Host**, and select `faers-master`. Select Linux if VS Code asks for the remote operating system.

The lower-left VS Code status area should say `SSH: faers-master`. A terminal opened now is an EC2 terminal, even though it appears inside VS Code.

## 7. Verify the EC2 identity that S3 will see

Open **Terminal → New Terminal** in the connected VS Code window and run each command separately:

```bash
hostname
```

```bash
whoami
```

```bash
aws --version
```

```bash
aws configure list
```

```bash
aws sts get-caller-identity
```

The last command returns an account number and ARN. That ARN, or its underlying IAM role, must match the identity the bucket owner granted.

The preferred setup is an IAM role attached to the EC2 instance. In that setup, do not run `aws configure` and do not paste permanent access keys into EC2. The AWS CLI and Spark obtain temporary credentials from the instance role.

## 8. Prove shared S3 access from the EC2 terminal

Read test:

```bash
aws s3 ls s3://YOUR_FAERS_INPUT_BUCKET/processed/faers_full/
```

More detailed read test:

```bash
aws s3 ls s3://YOUR_FAERS_INPUT_BUCKET/processed/faers_full/ --recursive | head -20
```

If both commands show objects, your EC2 identity has working read access. You can run from your own AWS account.

Test write access only in the team's agreed results prefix:

```bash
date -u > /tmp/franbon_s3_access_test.txt
```

```bash
aws s3 cp /tmp/franbon_s3_access_test.txt s3://YOUR_FAERS_INPUT_BUCKET/results/access-tests/franbon/access_test.txt
```

```bash
aws s3 rm s3://YOUR_FAERS_INPUT_BUCKET/results/access-tests/franbon/access_test.txt
```

A successful upload and removal prove that the pipeline can create results. Do not test by modifying or deleting anything under `raw/` or `processed/faers_full/`.

### If you receive `AccessDenied`

Run `aws sts get-caller-identity` again and send only the returned ARN to the bucket owner. Ask them to compare it with the principal in the bucket policy. Cross-account access normally needs both:

1. an IAM policy on your role allowing the required S3 actions; and
2. a bucket policy in the bucket owner's account allowing that role.

For this project, the role needs read/list permission for the source prefix and write permission for the agreed versioned analytical and results prefixes. Do not request permission to delete raw source files.

### If AWS reports `Unable to locate credentials`

The EC2 instance does not have a usable role or credential source. In your EC2 console, inspect **Actions → Security → Modify IAM role**. Attach the course/project role that the bucket owner authorized, if your account permissions allow it. Then rerun `aws sts get-caller-identity`.

## 9. Put the corrected project on EC2

The recommended route is GitHub:

1. Download and unzip the corrected package on Windows.
2. Add its contents to a branch of the group repository.
3. Commit and push the branch.
4. In the EC2 terminal, clone or pull that repository.

For a new clone:

```bash
cd ~
```

```bash
git clone YOUR_GROUP_REPOSITORY_URL faers-portfolio
```

```bash
cd ~/faers-portfolio
```

For an existing clone:

```bash
cd ~/faers-portfolio
```

```bash
git status
```

```bash
git pull
```

Use `pwd` and `ls` to confirm that the directory containing `README.md`, `src/`, `scripts/`, and `requirements.txt` is open. In VS Code, choose **File → Open Folder** and open that same remote folder.

## 10. Verify Spark before running the project

```bash
spark-submit --version
```

For an Amazon EMR/YARN cluster:

```bash
yarn node -list
```

If active worker nodes appear, set:

```bash
export SPARK_MASTER=yarn
```

For a standalone EC2 Spark cluster, inspect the Java processes on the master:

```bash
jps
```

You should see a Spark `Master` process. Open the master web UI through a VS Code forwarded port or check it locally from EC2. The UI should show at least two alive workers. Set the private master URL supplied by the class setup:

```bash
export SPARK_MASTER=spark://MASTER_PRIVATE_DNS_OR_IP:7077
```

Do not use the public DNS between Spark master and workers when they share a VPC. Use the private DNS or private IP used by the cluster configuration.

If `spark-submit` exists but no workers are alive, the job can fall back to insufficient compute or fail. Start/fix the workers before running the data pipeline.

## 11. Prepare the Python environment

Use the Python version already supported by the course Spark installation. Avoid replacing the system Spark installation with a different PySpark version.

```bash
python3 --version
```

```bash
python3 -m venv --system-site-packages .venv
```

```bash
source .venv/bin/activate
```

Install only missing driver-side packages if needed:

```bash
python3 -m pip install boto3 pandas matplotlib numpy
```

Spark scripts must be started with `spark-submit`, not `python script.py`.

## 12. Use `tmux` so closing the PC does not kill the job

Check whether `tmux` exists:

```bash
tmux -V
```

Start a named session:

```bash
tmux new -s faers
```

Inside that session, return to the project and reactivate the environment:

```bash
cd ~/faers-portfolio
```

```bash
source .venv/bin/activate
```

Set the master again because environment variables from an earlier shell may not exist inside the new session:

```bash
export SPARK_MASTER=yarn
```

Or use the standalone `spark://...:7077` URL.

To detach without stopping the job, press `Ctrl+B`, release both keys, then press `D`. You may then close VS Code or turn off the PC. Reconnect later and run:

```bash
tmux attach -t faers
```

## 13. Run the inventory safely

From the project root inside `tmux`:

```bash
bash scripts/run_foundation.sh
```

The script runs only the source inventory and then stops. Review:

```bash
cat outputs/inventory/inventory_summary.json
```

```bash
head -30 outputs/inventory/inventory_by_period.csv
```

Confirm the minimum year, maximum year, number of periods, total source rows, distinct report IDs, and missing report IDs with the team.

## 14. Continue only after the inventory is accepted

```bash
CONTINUE_AFTER_INVENTORY=yes bash scripts/run_foundation.sh
```

That command reruns the inventory, builds `faers_analytics_v1`, validates it, and creates final EDA tables. Do not add `--overwrite` during the first run.

The validation file must show `PASS`:

```bash
cat outputs/validation_report.json
```

## 15. When you reconnect another day

1. Start the Windows PC and sign in to AWS.
2. If the EC2 instances remained running, do not start new ones.
3. If the master was restarted, copy its new public DNS and update the VS Code SSH config.
4. Connect to `faers-master` in VS Code.
5. Open the remote repository folder.
6. Run `tmux ls`.
7. Reattach with `tmux attach -t faers`.
8. Check the Spark UI and S3 outputs before submitting another job.

## 16. Common errors

| Error | Most likely cause | First action |
|---|---|---|
| VS Code SSH timeout | Instance stopped, wrong DNS, or port 22 blocked | Confirm `Running`, copy current public DNS, and restrict/open SSH from My IP. |
| `Permission denied (publickey)` | Wrong `.pem` file or Linux username | Confirm the instance key pair and try `ubuntu` versus `ec2-user`. |
| `Unable to locate credentials` | No EC2 instance role or expired temporary credentials | Check `aws configure list` and the instance IAM role. |
| S3 `AccessDenied` | The ARN used on EC2 differs from the authorized ARN, or one side of cross-account policy is missing | Send the `get-caller-identity` ARN to the bucket owner. |
| S3 read works but write fails | Access is read-only or output prefix is not allowed | Request `PutObject` for the agreed processed/results prefixes. |
| `No FileSystem for scheme s3a` | Spark lacks the Hadoop S3 connector | Use the course/EMR Spark setup or install matching Hadoop AWS libraries at cluster level. |
| Connection refused for `spark://...:7077` | Spark master is stopped, URL is wrong, or cluster security group blocks workers | Check `jps`, master UI, private address, and security-group-to-security-group access. |
| Master UI shows zero workers | Worker services are stopped or cannot reach the master | Start workers and inspect worker logs before submitting. |
| Job ends when VS Code closes | It ran in the normal SSH shell | Run long jobs inside `tmux`. |
| `No space left on device` | Driver or Spark temporary directory filled the EBS volume | Stop the job, inspect `df -h`, and clean only known temporary/output files or expand the volume. |

## 17. Official references

- [AWS: connect to an EC2 Linux instance](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/EC2_GetStarted.html)
- [AWS: attach an IAM role to an EC2 instance](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/attach-iam-role.html)
- [AWS: S3 access management](https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-management.html)
- [Microsoft: VS Code Remote-SSH](https://code.visualstudio.com/docs/remote/ssh)
- [Apache Spark: standalone cluster mode](https://spark.apache.org/docs/latest/spark-standalone.html)

