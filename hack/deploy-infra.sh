#!/bin/bash

set -e

source .env

# Check if the AWS credentials are valid
if ! aws sts get-caller-identity > /dev/null; then
    echo "Run 'aws sso login' to login to AWS"
    exit 1
fi

ROOT_DIR=$(dirname "$(dirname "$(realpath "$0")")")
cd "${ROOT_DIR}"

sam build
sam deploy --no-confirm-changeset --no-fail-on-empty-changeset
