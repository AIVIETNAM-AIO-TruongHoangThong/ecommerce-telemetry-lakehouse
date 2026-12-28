#!/bin/sh
set -eu

# Wait for MinIO to become reachable
until mc alias set local "${MINIO_ENDPOINT}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null 2>&1; do
    echo "Waiting for MinIO at ${MINIO_ENDPOINT}..."
    sleep 2
done

BUCKET="${MINIO_BUCKET:-ecommerce-lakehouse}"

# Create lakehouse bucket idempotently
mc mb --ignore-existing "local/${BUCKET}"

# Cost Optimization (AWS WAF): Expire DLQ quarantined files automatically after 30 days
mc ilm rule add --prefix "dlq/" --expire-days 30 "local/${BUCKET}" >/dev/null 2>&1 || true

# Security (AWS WAF Least Privilege): Create scoped service user for Lakehouse apps
if [ -n "${MINIO_APP_ACCESS_KEY:-}" ] && [ -n "${MINIO_APP_SECRET_KEY:-}" ]; then
    cat > /tmp/lakehouse-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": ["arn:aws:s3:::${BUCKET}"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": ["arn:aws:s3:::${BUCKET}/*"]
    }
  ]
}
EOF
    mc admin policy create local lakehouse-rw /tmp/lakehouse-policy.json >/dev/null 2>&1 || true
    mc admin user add local "${MINIO_APP_ACCESS_KEY}" "${MINIO_APP_SECRET_KEY}" >/dev/null 2>&1 || true
    mc admin policy attach local lakehouse-rw --user "${MINIO_APP_ACCESS_KEY}" >/dev/null 2>&1 || true
fi

echo "MinIO initialization completed for bucket '${BUCKET}'."
