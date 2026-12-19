#!/usr/bin/env bash

set -u

BUCKET="${1:-YOUR_FAERS_INPUT_BUCKET}"
OUT="outputs/project_audit"

mkdir -p "$OUT"

{
    echo "AUDIT TIME"
    date -u

    echo
    echo "AWS IDENTITY"
    aws sts get-caller-identity

    echo
    echo "BUCKET ACCESS"
    aws s3api head-bucket --bucket "$BUCKET"
    aws s3api get-bucket-location --bucket "$BUCKET"
} > "$OUT/access.txt" 2>&1

if ! aws s3api list-objects-v2 \
    --bucket "$BUCKET" \
    --output json \
    > "$OUT/objects.json"
then
    echo "FAILED: Cannot list s3://$BUCKET/"
    cat "$OUT/access.txt"
    exit 2
fi

python3 - "$BUCKET" "$OUT/objects.json" > "$OUT/bucket_summary.txt" <<'PY'
import collections
import json
import pathlib
import sys

bucket = sys.argv[1]
source = pathlib.Path(sys.argv[2])

data = json.loads(source.read_text())
objects = data.get("Contents", [])

total_bytes = sum(int(obj.get("Size", 0)) for obj in objects)
top_level = collections.Counter()
extensions = collections.Counter()
parquet_prefixes = collections.Counter()

for obj in objects:
    key = obj["Key"]
    size = int(obj.get("Size", 0))
    parts = key.split("/")

    top = parts[0] if parts else "(root)"
    top_level[(top, "objects")] += 1
    top_level[(top, "bytes")] += size

    suffix = pathlib.PurePosixPath(key).suffix.lower() or "(none)"
    extensions[suffix] += 1

    if suffix == ".parquet":
        prefix_parts = parts[: min(4, max(1, len(parts) - 1))]
        parquet_prefixes["/".join(prefix_parts)] += 1

print(f"Bucket: s3://{bucket}/")
print(f"Objects: {len(objects):,}")
print(f"Total size: {total_bytes / 1024**3:,.2f} GiB")

print("\nTOP-LEVEL PREFIXES")
for top in sorted({key[0] for key in top_level}):
    count = top_level[(top, "objects")]
    size = top_level[(top, "bytes")] / 1024**3
    print(f"{top:35s} {count:8,d} objects {size:12,.2f} GiB")

print("\nFILE EXTENSIONS")
for extension, count in extensions.most_common():
    print(f"{extension:15s} {count:8,d}")

print("\nPARQUET PREFIXES")
for prefix, count in parquet_prefixes.most_common(30):
    print(f"{count:8,d}  s3://{bucket}/{prefix}")

print("\nFIRST 40 OBJECT KEYS")
for obj in sorted(objects, key=lambda item: item["Key"])[:40]:
    print(obj["Key"])
PY

{
    echo "CURRENT DIRECTORY"
    pwd

    echo
    echo "GIT REMOTES"
    git remote -v

    echo
    echo "CURRENT BRANCH"
    git branch --show-current

    echo
    echo "ALL BRANCHES"
    git branch -a

    echo
    echo "WORKING TREE"
    git status --short

    echo
    echo "RECENT COMMITS"
    git log --oneline --decorate -20

    echo
    echo "COMMIT CONTRIBUTORS"
    git shortlog -sne --all

    echo
    echo "PROJECT FILES"
    find src legacy_src scripts docs report \
        -maxdepth 4 \
        -type f \
        2>/dev/null |
        sort
} > "$OUT/repo_state.txt" 2>&1

echo
echo "===== BUCKET SUMMARY ====="
cat "$OUT/bucket_summary.txt"

echo
echo "===== REPOSITORY STATE ====="
cat "$OUT/repo_state.txt"

echo
echo "Audit complete."
echo "Files created:"
echo "  $OUT/access.txt"
echo "  $OUT/bucket_summary.txt"
echo "  $OUT/repo_state.txt"
