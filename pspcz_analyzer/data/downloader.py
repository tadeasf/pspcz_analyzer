"""Download and extract ZIP files from psp.cz open data."""

import os
import zipfile
from pathlib import Path

from loguru import logger

from pspcz_analyzer.config import (
    DEFAULT_CACHE_DIR,
    EXTRACTED_DIR,
    PERIOD_YEARS,
    POSLANCI_URL,
    RAW_DIR,
    SCHUZE_URL,
    TISKY_URL,
    VOTING_URL_TEMPLATE,
)
from pspcz_analyzer.fileio import assert_zip_intact, stream_to_atomic
from pspcz_analyzer.psp_http import psp_client


def _ensure_dirs(cache_dir: Path) -> tuple[Path, Path]:
    raw = cache_dir / RAW_DIR
    extracted = cache_dir / EXTRACTED_DIR
    raw.mkdir(parents=True, exist_ok=True)
    extracted.mkdir(parents=True, exist_ok=True)
    return raw, extracted


def _download_file(url: str, dest: Path, force: bool = False) -> Path:
    """Download a file if it doesn't exist or force is True.

    The payload is streamed to a temp file and moved into place atomically,
    then verified as an intact ZIP, so ``dest`` is either a complete archive
    or absent – never a truncated partial download.
    """
    if dest.exists() and not force:
        logger.info("Using cached {}", dest.name)
        return dest

    logger.info("Downloading {} ...", url)
    with psp_client(timeout=120) as client:
        with client.stream("GET", url) as response:
            response.raise_for_status()
            stream_to_atomic(response, dest)

    _verify_zip(dest)
    logger.info("Downloaded {} ({:.1f} MB)", dest.name, dest.stat().st_size / 1e6)
    return dest


def _verify_zip(zip_path: Path) -> None:
    """Verify a freshly downloaded archive, discarding it if corrupt.

    A truncated download would otherwise pass the mtime freshness check and
    fail extraction on every subsequent run. Removing it here makes the
    failure loud now and self-heals with a clean re-download next run.

    Raises:
        zipfile.BadZipFile: If the archive is corrupt (after deleting it).
    """
    try:
        assert_zip_intact(zip_path)
    except zipfile.BadZipFile:
        logger.error("Downloaded archive {} is corrupt – removing for re-download", zip_path.name)
        zip_path.unlink(missing_ok=True)
        raise


def _extract_zip(zip_path: Path, dest_dir: Path) -> Path:
    """Extract a ZIP file into dest_dir/<stem>/."""
    extract_to = dest_dir / zip_path.stem
    if extract_to.exists():
        # Re-extract if ZIP is newer than extracted dir
        if zip_path.stat().st_mtime <= extract_to.stat().st_mtime:
            logger.info("Already extracted {}", extract_to.name)
            return extract_to

    logger.info("Extracting {} ...", zip_path.name)
    extract_to.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "r") as zf:
        zf.extractall(extract_to)

    # Touch directory mtime so the parquet cache layer detects fresh data.
    # On Linux, extractall() over existing files does NOT update dir mtime.
    os.utime(extract_to)

    logger.info("Extracted to {}", extract_to)
    return extract_to


def download_voting_data(
    period: int,
    cache_dir: Path = DEFAULT_CACHE_DIR,
    force: bool = False,
) -> Path:
    """Download and extract voting data for a given electoral period.

    Returns the path to the extracted directory.
    """
    year = PERIOD_YEARS[period]
    raw, extracted = _ensure_dirs(cache_dir)

    zip_name = f"hl-{year}ps.zip"
    url = VOTING_URL_TEMPLATE.format(year=year)
    zip_path = _download_file(url, raw / zip_name, force=force)
    return _extract_zip(zip_path, extracted)


def download_poslanci_data(
    cache_dir: Path = DEFAULT_CACHE_DIR,
    force: bool = False,
) -> Path:
    """Download and extract MP/party data.

    Returns the path to the extracted directory.
    """
    raw, extracted = _ensure_dirs(cache_dir)

    zip_path = _download_file(POSLANCI_URL, raw / "poslanci.zip", force=force)
    return _extract_zip(zip_path, extracted)


def download_schuze_data(
    cache_dir: Path = DEFAULT_CACHE_DIR,
    force: bool = False,
) -> Path:
    """Download and extract session/agenda data."""
    raw, extracted = _ensure_dirs(cache_dir)
    zip_path = _download_file(SCHUZE_URL, raw / "schuze.zip", force=force)
    return _extract_zip(zip_path, extracted)


def download_tisky_data(
    cache_dir: Path = DEFAULT_CACHE_DIR,
    force: bool = False,
) -> Path:
    """Download and extract parliamentary prints data."""
    raw, extracted = _ensure_dirs(cache_dir)
    zip_path = _download_file(TISKY_URL, raw / "tisky.zip", force=force)
    return _extract_zip(zip_path, extracted)
