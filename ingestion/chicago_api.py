import requests

API_URL = "https://data.cityofchicago.org/resource/85ca-t3if.json"
PAGE_SIZE = 10_000

def fetch_crashes(start_date, end_date):
    offset = 0

    while True:
        params = {
           "$select": "*,:created_at,:updated_at",
           "$where": (
                f"crash_date >= '{start_date}' "
                f"AND crash_date < '{end_date}'"
            ),
            "$order": "crash_record_id ASC",
            "$limit": PAGE_SIZE,
            "$offset": offset,
        }

        response = requests.get(
            API_URL,
            params=params,
            timeout=60
        )

        response.raise_for_status()

        records = response.json()

        if not records:
            break

        yield records

        offset += len(records)

