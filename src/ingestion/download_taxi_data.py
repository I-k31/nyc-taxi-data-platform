from pathlib import Path
import requests

YEAR = 2025
MONTH = 1

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

FILENAME = f"yellow_tripdata_{YEAR}-{MONTH:02d}.parquet"

URL = f"{BASE_URL}/{FILENAME}"

OUTPUT_DIR = Path("data/bronze")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_PATH = OUTPUT_DIR / FILENAME


def download_taxi_data():
    if OUTPUT_PATH.exists():
        print(f"File already exists: {OUTPUT_PATH}")
        return

    print(f"Downloading {FILENAME}...")

    response = requests.get(URL, stream=True, timeout=60)
    response.raise_for_status()

    with open(OUTPUT_PATH, "wb") as file:
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            if chunk:
                file.write(chunk)

    print(f"Download complete: {OUTPUT_PATH}")


if __name__ == "__main__":
    download_taxi_data()
