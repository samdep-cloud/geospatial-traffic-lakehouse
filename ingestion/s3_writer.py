import json
import boto3

s3 = boto3.client('s3')

def write_batch(bucket, key, records):
    body = "\n".join(json.dumps(record) for record in records)

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson",
    )