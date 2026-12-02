import os
from datetime import datetime, timezone
from dotenv import load_dotenv
from uuid import uuid4

from ingestion.chicago_api import fetch_crashes
from ingestion.s3_writer import write_batch

def main():
    load_dotenv()

    bucket = os.environ["S3_BUCKET"]

    ingestion_date = datetime.now(timezone.utc).date().isoformat()
    run_id = uuid4().hex

    prefix = (
        "geospatial-traffic-lakehouse/raw/chicago/crashes/"
        f"ingestion_date={ingestion_date}/"
        f"run_id={run_id}"
    )

    total_records = 0

    for i, batch in enumerate(
        fetch_crashes("2026-01-01", "2027-01-01")
    ):
        key = f"{prefix}/part-{i:05d}.json"

        write_batch(bucket, key, batch)

        total_records += len(batch)

        print(f"Uploaded {key}: {len(batch)} records")
    
    print(f"Ingestion complete: {total_records} records")


if __name__ == "__main__":
    main()



