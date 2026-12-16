"""Extract the nine expected files from an official Kaggle dataset download."""
import argparse
from pathlib import Path, PurePosixPath
import shutil
from zipfile import ZipFile, is_zipfile
from tempfile import TemporaryDirectory
from urllib.request import Request, urlopen

from pipeline.catalog import SOURCES, inspect_sources


def extract(archive: Path, target: Path):
    target.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive) as source:
        for name, _ in SOURCES.values():
            matches = [member for member in source.infolist()
                       if not member.is_dir() and PurePosixPath(member.filename).name == name]
            if len(matches) != 1:
                raise ValueError(f"ZIP must contain exactly one {name}")
            # Only known filenames ever reach disk (no traversal or arbitrary files).
            with source.open(matches[0]) as stream, (target / name).open("wb") as output:
                shutil.copyfileobj(stream, output)
    return inspect_sources(target)


def download_and_extract(target: Path):
    url = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"
    with TemporaryDirectory(prefix="olist-download-") as tmp:
        archive = Path(tmp) / "olist.zip"
        request = Request(url, headers={"User-Agent": "ecommerce-data-platform/1.0"})
        try:
            with urlopen(request, timeout=120) as response, archive.open("wb") as output:
                shutil.copyfileobj(response, output)
        except OSError as exc:
            raise RuntimeError("Kaggle download unavailable. Download the ZIP from the official dataset page and supply its path.") from exc
        if not is_zipfile(archive):
            raise ValueError("Kaggle did not return a ZIP. Download from the official page manually.")
        return extract(archive, target)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", nargs="?", type=Path, help="ZIP downloaded from Kaggle's Olist dataset page")
    parser.add_argument("--download", action="store_true", help="Try the official public Kaggle download directly")
    parser.add_argument("--output", type=Path, default=Path("data/olist"))
    args = parser.parse_args()
    if bool(args.archive) == args.download:
        parser.error("supply an archive path OR --download")
    m = download_and_extract(args.output) if args.download else extract(args.archive, args.output)
    for table, info in m["tables"].items():
        print(f"{table}: {info['rows']} rows")
