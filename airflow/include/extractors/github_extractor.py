import logging

import requests

from . import AbstractExtractor

_REPO_CONTENTS = "https://api.github.com/repos/henriquepgomide/caRtola/contents"
_RAW_ROOT = "https://raw.githubusercontent.com/henriquepgomide/caRtola"
# Last published layout that still includes the mapping and match files
# removed from master after the data/01_raw reorganization.
_ARCHIVE_REF = "6f671d63"
_STATIC_FILES = ("times_ids.csv", "posicoes_ids.csv")
_YEAR_FALLBACKS = {
    2017: ("2017_partidas.csv", "2017_jogadores.csv"),
    2018: ("2018_partidas.csv", "2018_jogadores.csv"),
    2019: ("2019_partidas.csv",),
    2020: ("2020_partidas.csv",),
}


class GithubExtractor(AbstractExtractor):
    def __init__(self, path):
        self.base_url = f"{_REPO_CONTENTS}/data/01_raw"
        self.path = path

    def extract(self, mode, **kwargs):
        logical_date = kwargs["logical_date"]

        if mode == "static":
            self.extract_static_files(logical_date)
        elif mode == "dynamic":
            self.extract_dynamic_files(logical_date)

    def normalize_filename(self, blob_name, year=""):
        normalized_name = blob_name.replace(year, "")
        normalized_name = normalized_name.replace(".csv", "")
        normalized_name = normalized_name.replace("-", "_")
        normalized_name = "_".join([x for x in normalized_name.split("_") if x])
        return normalized_name

    def list_blobs(self, url):
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, list):
            message = payload.get("message", payload) if isinstance(payload, dict) else payload
            raise ValueError(f"GitHub contents response for {url} is not a file list: {message}")
        return payload

    def save_normalized_file(self, download_url, logical_date, blob_name, year=""):
        normalized_name = self.normalize_filename(blob_name, year=year)

        if normalized_name.startswith("rodada"):
            suffix = normalized_name.split("_")[-1]
            normalized_name = "rodada"
        else:
            suffix = "1"

        folder = f"{self.path}/{logical_date.date()}/{normalized_name}"
        filename = f"{suffix}.csv"
        self.save_file(download_url, folder, filename)

    def extract_static_files(self, logical_date):
        logging.info("Starting extraction...")
        for filename in _STATIC_FILES:
            download_url = f"{_RAW_ROOT}/{_ARCHIVE_REF}/data/{filename}"
            self.save_normalized_file(download_url, logical_date, filename)
        logging.info("Success...")

    def extract_dynamic_files(self, logical_date):
        year = logical_date.year
        blob_list = self.list_blobs(f"{self.base_url}/{year}")
        present = set()

        logging.info("Starting extraction...")
        for blob in blob_list:
            if blob["name"].endswith(".csv"):
                present.add(blob["name"])
                self.save_normalized_file(
                    blob["download_url"],
                    logical_date,
                    blob["name"],
                    year=str(year),
                )

        for filename in _YEAR_FALLBACKS.get(year, ()):
            if filename not in present:
                download_url = f"{_RAW_ROOT}/{_ARCHIVE_REF}/data/{year}/{filename}"
                logging.info(f"Downloading archived file {filename}...")
                self.save_normalized_file(
                    download_url,
                    logical_date,
                    filename,
                    year=str(year),
                )
        logging.info("Success...")
