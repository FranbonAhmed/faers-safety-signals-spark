# Copy to project_paths.sh and replace placeholders for your AWS environment.
export ACCOUNT_ID="YOUR_AWS_ACCOUNT_ID"
export INPUT_ROOT="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_latest_v2"
export FEATURE_ROOT="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_ml/features/drug_reaction_quarter"
export OUTPUT_ROOT="s3a://YOUR_FAERS_OUTPUT_BUCKET/faers-portfolio/final_v1"
export MASTER_PRIVATE_IP="MASTER_PRIVATE_IP"
export SPARK_MASTER="spark://${MASTER_PRIVATE_IP}:7077"
