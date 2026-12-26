import json
import os

import boto3
from botocore.client import Config


class StorageClient:
    def __init__(self):
        self.s3 = boto3.client(
            's3',
            endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "admin"),        
            aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "adminpassword"), 
            config=Config(signature_version='s3v4'),
            region_name='us-east-1' 
        )
        self.bucket_name = "workflow-artifacts"
        self._ensure_bucket_exists()

    def _ensure_bucket_exists(self):
        try:
            self.s3.head_bucket(Bucket=self.bucket_name)
        except self.s3.exceptions.ClientError:
            self.s3.create_bucket(Bucket=self.bucket_name)

    def upload_task_output(self, workflow_id: int, task_name: str, data: dict) -> str:
        """Uploads JSON data to MinIO and returns the S3 URI."""
        object_key = f"workflows/{workflow_id}/{task_name}_output.json"
        
        self.s3.put_object(
            Bucket=self.bucket_name,
            Key=object_key,
            Body=json.dumps(data),
            ContentType='application/json'
        )
        
        return f"s3://{self.bucket_name}/{object_key}"

    def download_task_output(self, uri: str) -> dict:
        if not uri.startswith("s3://"):
            raise ValueError(f"Invalid S3 URI: {uri}")
        
        # Strip 's3://' and split at the first slash to separate bucket and key
        path = uri[5:]
        bucket, key = path.split("/", 1)

        response = self.s3.get_object(Bucket=bucket, Key=key)
        payload = response['Body'].read().decode('utf-8')
        
        return json.loads(payload)