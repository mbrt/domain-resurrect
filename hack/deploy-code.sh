#!/bin/bash

set -e

source .env

BUCKET_NAME=${1:?}

# Check if the AWS credentials are valid
if ! aws sts get-caller-identity > /dev/null; then
    echo "Run 'aws sso login' to login to AWS"
    exit 1
fi

ROOT_DIR=$(dirname "$(dirname "$(realpath "$0")")")
cd "${ROOT_DIR}"

go build -o mapper .

CODE=(
    mapper
    reducer.py
    prepare_trust_dataset.py
    uv.lock
    .python-version
    pyproject.toml
    hack/run-full.sh
)

for file in "${CODE[@]}"; do
    dest_name=$(basename "$file")
    aws s3 cp "$file" "s3://$BUCKET_NAME/code/$dest_name"
done
