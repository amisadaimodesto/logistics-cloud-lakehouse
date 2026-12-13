import os
import boto3
from botocore.exceptions import ClientError

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:8333")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "admin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "password123")
S3_REGION = os.getenv("S3_REGION", "us-east-1")

BUCKETS = ["bronze", "silver", "gold"]


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name=S3_REGION,
    )


def ensure_buckets():
    s3 = get_s3_client()
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    for bucket in BUCKETS:
        if bucket not in existing:
            s3.create_bucket(Bucket=bucket)
            print(f"Bucket criado: {bucket}")
        else:
            print(f"Bucket já existente: {bucket}")
    return [b["Name"] for b in s3.list_buckets().get("Buckets", [])]


if __name__ == "__main__":
    ativos = ensure_buckets()
    print("Buckets ativos no Data Lake:", ativos)
