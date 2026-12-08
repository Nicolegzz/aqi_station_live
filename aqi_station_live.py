#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
import warnings
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import quote, urljoin

warnings.filterwarnings("ignore", message="urllib3 v2 only supports OpenSSL.*")

import requests
import urllib3
from loguru import logger
from lxml import etree


CNEMC_STATION_URL = "https://air.cnemc.cn:18007/CityData/GetAQIDataPublishLive?cityName={city_name}"
WEATHERCN_RANK_URL = "http://pc.weathercn.com/air/rank?partner=&p_source=&p_type=jump&areatype=&order=0#855"

OUTPUT_COLUMNS = [
    "city_code",
    "stationcode",
    "datatime",
    "latitude",
    "longitude",
    "pm25",
    "so2",
    "aqi",
    "co",
    "no2",
    "o3",
    "pm10",
    "primarypollutant",
]

CNEMC_HEADERS = {
    "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json,*/*;q=0.8",
    "accept-language": "zh-CN,zh;q=0.9,en;q=0.8",
    "connection": "close",
    "referer": "https://air.cnemc.cn:18007/",
    "user-agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0 Safari/537.36"
    ),
}

WEATHERCN_HEADERS = {
    "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "accept-language": "zh-CN,zh;q=0.9,en;q=0.8",
    "connection": "close",
    "user-agent": CNEMC_HEADERS["user-agent"],
}

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


@dataclass(frozen=True)
class CityConfig:
    city_code: str
    city_name: str


@dataclass(frozen=True)
class SupplementTarget:
    city_name: str
    province: str = ""
    city_code: str = ""
    stationcode: str = ""
    latitude: str = ""
    longitude: str = ""
    enabled: bool = True
    always: bool = False


@dataclass(frozen=True)
class WeatherRankEntry:
    city_name: str
    province: str
    quality: str
    aqi: str
    href: str
    air_id: str


def build_arg_parser() -> argparse.ArgumentParser:
    base_dir = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(
        description="Fetch hourly live AQI station data from CNEMC, then supplement/fallback from weathercn."
    )
    parser.add_argument("--city-code", default=str(base_dir / "config" / "city_code.csv"), help="CNEMC city config CSV.")
    parser.add_argument(
        "--supplement-cities",
        default=str(base_dir / "config" / "supplement_cities.csv"),
        help="Weathercn supplement city CSV.",
    )
    parser.add_argument("--output-dir", default=str(base_dir / "data"), help="Output root directory.")
    parser.add_argument("--timeout", type=int, default=20, help="HTTP timeout in seconds.")
    parser.add_argument("--retries", type=int, default=3, help="HTTP retry count.")
    parser.add_argument("--workers", type=int, default=8, help="CNEMC concurrent workers.")
    parser.add_argument("--supplement-workers", type=int, default=1, help="Weathercn detail concurrent workers.")
    parser.add_argument(
        "--min-success-rate",
        type=float,
        default=0.5,
        help="If CNEMC city request success rate is lower than this value, use weathercn fallback only.",
    )
    parser.add_argument("--no-supplement", action="store_true", help="Disable weathercn supplement records.")
    parser.add_argument(
        "--force-supplement",
        action="store_true",
        help="Fetch all enabled supplement cities even when CNEMC already covers the city.",
    )
    parser.add_argument("--limit-cities", type=int, default=0, help="Only fetch the first N CNEMC cities; for testing.")
    parser.add_argument("--daemon", action="store_true", help="Run forever and start once per hour at minute 25.")
    parser.add_argument("--run-minute", type=int, default=25, choices=range(0, 60), help="Daemon run minute.")
    parser.add_argument("--log-file", default="", help="Optional log file path.")
    return parser


def setup_logging(log_file: str = "") -> None:
    logger.remove()
    logger.add(sys.stderr, level="INFO", format="{time:YYYY-MM-DD HH:mm:ss} | {level:<7} | {message}")
    if log_file:
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        logger.add(log_file, level="INFO", rotation="10 MB", retention=10, encoding="utf-8")


def request_text(
    url: str,
    *,
    timeout: int,
    retries: int,
    verify: bool = True,
    headers: Optional[Dict[str, str]] = None,
    response_meta: Optional[Dict[str, str]] = None,
) -> str:
    last_error: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, headers=headers or CNEMC_HEADERS, timeout=timeout, verify=verify)
            response.encoding = response.encoding or response.apparent_encoding or "utf-8"
            if response_meta is not None:
                response_meta.clear()
                response_meta.update(
                    {
                        "status_code": str(response.status_code),
                        "url": response.url,
                        "content_type": response.headers.get("Content-Type", ""),
                    }
                )
            if response.status_code == 200 and response.text:
                return response.text
            last_error = RuntimeError(f"HTTP {response.status_code}, body={response.text[:120]!r}")
        except Exception as exc:  # noqa: BLE001
            last_error = exc
        if attempt < retries:
            time.sleep(min(2 * attempt, 5))
    raise RuntimeError(f"request failed: {url}; {last_error}")


def load_city_configs(path: Path, limit: int = 0) -> List[CityConfig]:
    rows: List[CityConfig] = []
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        for item in reader:
            city_code = clean_text(item.get("CityCode") or item.get("city_code"))
            city_name = clean_text(item.get("CityName") or item.get("city_name"))
            if city_code and city_name:
                rows.append(CityConfig(city_code=city_code, city_name=city_name))
                if limit and len(rows) >= limit:
                    break
    if not rows:
        raise RuntimeError(f"no city configs loaded from {path}")
    return rows


def load_supplement_targets(path: Path) -> List[SupplementTarget]:
    if not path.exists():
        logger.warning(f"supplement config not found: {path}")
        return []

    targets: List[SupplementTarget] = []
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        sample = file.read(2048)
        file.seek(0)
        try:
            has_header = csv.Sniffer().has_header(sample) if sample.strip() else False
        except csv.Error:
            has_header = True
        if has_header:
            reader: Iterable[Dict[str, str]] = csv.DictReader(file)
        else:
            raw_reader = csv.reader(file)
            reader = ({"city_name": row[0]} for row in raw_reader if row)

        for item in reader:
            city_name = clean_text(item.get("city_name") or item.get("CityName"))
            if not city_name:
                continue
            enabled = parse_bool(item.get("enabled", "1"))
            always = parse_bool(item.get("always", "0"))
            targets.append(
                SupplementTarget(
                    city_name=city_name,
                    province=clean_text(item.get("province") or item.get("Province")),
                    city_code=clean_text(item.get("city_code") or item.get("CityCode")),
                    stationcode=clean_text(item.get("stationcode") or item.get("StationCode")),
                    latitude=clean_text(item.get("latitude") or item.get("Latitude")),
                    longitude=clean_text(item.get("longitude") or item.get("Longitude")),
                    enabled=enabled,
                    always=always,
                )
            )
    return [target for target in targets if target.enabled]


def fetch_cnemc_city(config: CityConfig, *, timeout: int, retries: int) -> Tuple[CityConfig, bool, List[Dict[str, str]], str]:
    url = CNEMC_STATION_URL.format(city_name=quote(config.city_name))
    try:
        text = request_text(url, timeout=timeout, retries=retries, verify=False, headers=CNEMC_HEADERS)
        if text.strip().lower() == "null":
            return config, True, [], ""
        data = json.loads(text)
        if not isinstance(data, list):
            return config, False, [], f"unexpected JSON type: {type(data).__name__}"
        return config, True, [normalize_cnemc_station(config, item) for item in data if isinstance(item, dict)], ""
    except Exception as exc:  # noqa: BLE001
        return config, False, [], str(exc)


def fetch_cnemc_stations(
    configs: Sequence[CityConfig], *, timeout: int, retries: int, workers: int
) -> Tuple[List[Dict[str, str]], Dict[str, Any]]:
    rows: List[Dict[str, str]] = []
    failed: List[Tuple[str, str]] = []
    success_count = 0
    empty_count = 0

    with ThreadPoolExecutor(max_workers=max(1, workers)) as executor:
        futures = [executor.submit(fetch_cnemc_city, config, timeout=timeout, retries=retries) for config in configs]
        for future in as_completed(futures):
            config, ok, city_rows, error = future.result()
            if ok:
                success_count += 1
                if not city_rows:
                    empty_count += 1
                rows.extend(city_rows)
            else:
                failed.append((config.city_name, error))

    if failed:
        for city_name, error in failed[:10]:
            logger.warning(f"CNEMC failed city={city_name}: {error}")
        if len(failed) > 10:
            logger.warning(f"CNEMC failed city omitted: {len(failed) - 10}")

    stats = {
        "total_city": len(configs),
        "success_city": success_count,
        "empty_city": empty_count,
        "failed_city": len(failed),
        "success_rate": success_count / len(configs) if configs else 0.0,
        "station_rows": len(rows),
    }
    return rows, stats


def normalize_cnemc_station(config: CityConfig, item: Dict[str, Any]) -> Dict[str, str]:
    return {
        "city_code": config.city_code,
        "stationcode": clean_text(item.get("StationCode")),
        "datatime": format_timepoint(item.get("TimePoint")),
        "latitude": clean_text(item.get("Latitude")),
        "longitude": clean_text(item.get("Longitude")),
        "pm25": format_number(item.get("PM2_5")),
        "so2": format_number(item.get("SO2")),
        "aqi": format_number(item.get("AQI")),
        "co": format_number(item.get("CO"), multiplier=1000),
        "no2": format_number(item.get("NO2")),
        "o3": format_number(item.get("O3")),
        "pm10": format_number(item.get("PM10")),
        "primarypollutant": normalize_primary_pollutant(item.get("PrimaryPollutant")),
        "_area": clean_text(item.get("Area")) or config.city_name,
    }


def fetch_weathercn_rank(*, timeout: int, retries: int) -> List[WeatherRankEntry]:
    response_meta: Dict[str, str] = {}
    html = request_text(
        WEATHERCN_RANK_URL,
        timeout=timeout,
        retries=retries,
        verify=True,
        headers=WEATHERCN_HEADERS,
        response_meta=response_meta,
    )
    tree = etree.HTML(html)
    entries: List[WeatherRankEntry] = []
    if tree is not None:
        for row in tree.xpath('//*[@id="air-trend"]/table/tbody//tr'):
            texts = [clean_text(text) for text in row.xpath(".//text()") if clean_text(text)]
            hrefs = [clean_text(href) for href in row.xpath(".//a/@href") if clean_text(href)]
            if len(texts) < 5 or not hrefs:
                continue
            air_id_match = re.search(r"/air/([^/?#]+)/?", hrefs[0])
            entries.append(
                WeatherRankEntry(
                    city_name=texts[1],
                    province=texts[2],
                    quality=texts[3],
                    aqi=texts[4],
                    href=hrefs[0],
                    air_id=air_id_match.group(1) if air_id_match else texts[1],
                )
            )
    if not entries:
        title = ""
        if tree is not None:
            title = clean_text(" ".join(tree.xpath("//title//text()")))
        body_prefix = re.sub(r"\s+", " ", html).strip()[:240]
        raise RuntimeError(
            "weathercn rank page parsed zero rows; "
            f"status={response_meta.get('status_code', 'unknown')}, "
            f"url={response_meta.get('url', WEATHERCN_RANK_URL)}, "
            f"content_type={response_meta.get('content_type', 'unknown')!r}, "
            f"title={title!r}, body_prefix={body_prefix!r}"
        )
    return entries


def fetch_weathercn_detail(entry: WeatherRankEntry, *, timeout: int, retries: int) -> Dict[str, str]:
    url = urljoin("http://pc.weathercn.com", entry.href)
    html = request_text(url, timeout=timeout, retries=retries, verify=True, headers=WEATHERCN_HEADERS)
    tree = etree.HTML(html)
    values: Dict[str, str] = {}
    for node in tree.xpath('//*[@id="quality-detail-0"]/div[2]/div/div/div'):
        tokens = [clean_text(text) for text in node.xpath(".//text()") if clean_text(text)]
        key, value = parse_weathercn_pollutant(tokens)
        if key and value:
            values[key] = format_number(value)
    return values


def parse_weathercn_pollutant(tokens: Sequence[str]) -> Tuple[str, str]:
    if len(tokens) < 2:
        return "", ""
    if tokens[0].upper() in {"O", "NO", "SO"} and len(tokens) >= 3 and tokens[1] in {"2", "3"}:
        raw_key = f"{tokens[0]}{tokens[1]}"
        raw_value = tokens[2]
    else:
        raw_key = tokens[0]
        raw_value = tokens[1]

    key_map = {
        "PM2.5": "pm25",
        "PM25": "pm25",
        "PM10": "pm10",
        "O3": "o3",
        "NO2": "no2",
        "SO2": "so2",
        "CO": "co",
    }
    return key_map.get(raw_key.upper().replace(" ", ""), ""), raw_value


def build_weathercn_rows(
    targets: Sequence[SupplementTarget],
    *,
    covered_city_names: Sequence[str],
    datatime: str,
    timeout: int,
    retries: int,
    workers: int,
    force: bool,
) -> List[Dict[str, str]]:
    targets_to_fetch = pick_weathercn_targets(targets, covered_city_names=covered_city_names, force=force)
    if not targets_to_fetch:
        return []

    entries = fetch_weathercn_rank(timeout=timeout, retries=retries)
    rows: List[Dict[str, str]] = []
    jobs: List[Tuple[SupplementTarget, WeatherRankEntry]] = []
    seen_fallback_codes = set()
    for target in targets_to_fetch:
        entry = find_weathercn_entry(target, entries)
        if not entry:
            logger.warning(f"weathercn target not found in rank page: {target.city_name}")
            continue
        fallback_code = target.stationcode or entry.air_id
        if fallback_code in seen_fallback_codes:
            logger.warning(f"weathercn duplicate target skipped: {target.city_name} -> {entry.city_name}")
            continue
        seen_fallback_codes.add(fallback_code)
        jobs.append((target, entry))

    with ThreadPoolExecutor(max_workers=max(1, workers)) as executor:
        future_map = {
            executor.submit(fetch_weathercn_detail, entry, timeout=timeout, retries=retries): (target, entry)
            for target, entry in jobs
        }
        for future in as_completed(future_map):
            target, entry = future_map[future]
            try:
                detail = future.result()
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"weathercn detail failed city={target.city_name}: {exc}")
                detail = {}
            rows.append(normalize_weathercn_station(target, entry, detail, datatime))
    return rows


def pick_weathercn_targets(
    targets: Sequence[SupplementTarget], *, covered_city_names: Sequence[str], force: bool
) -> List[SupplementTarget]:
    covered = {normalize_city_name(name) for name in covered_city_names if name}
    picked: List[SupplementTarget] = []
    for target in targets:
        if force or target.always or not is_city_covered(normalize_city_name(target.city_name), covered):
            picked.append(target)
    return picked


def is_city_covered(target_city: str, covered_city_names: Sequence[str]) -> bool:
    if not target_city:
        return False
    for covered in covered_city_names:
        if not covered:
            continue
        if target_city == covered:
            return True
        if len(target_city) >= 2 and target_city in covered:
            return True
        if len(covered) >= 2 and covered in target_city:
            return True
    return False


def find_weathercn_entry(target: SupplementTarget, entries: Sequence[WeatherRankEntry]) -> Optional[WeatherRankEntry]:
    target_city = normalize_city_name(target.city_name)
    target_province = normalize_city_name(target.province)
    candidates = [entry for entry in entries if normalize_city_name(entry.city_name) == target_city]
    if target_province:
        province_matches = [entry for entry in candidates if normalize_city_name(entry.province) == target_province]
        if province_matches:
            return province_matches[0]
    return candidates[0] if candidates else None


def normalize_weathercn_station(
    target: SupplementTarget, entry: WeatherRankEntry, detail: Dict[str, str], datatime: str
) -> Dict[str, str]:
    stationcode = target.stationcode or f"WC{re.sub(r'[^0-9A-Za-z]+', '', entry.air_id) or normalize_city_name(entry.city_name)}"
    return {
        "city_code": target.city_code,
        "stationcode": stationcode,
        "datatime": datatime,
        "latitude": target.latitude,
        "longitude": target.longitude,
        "pm25": detail.get("pm25", ""),
        "so2": detail.get("so2", ""),
        "aqi": format_number(entry.aqi),
        "co": format_number(detail.get("co", ""), multiplier=1000),
        "no2": detail.get("no2", ""),
        "o3": detail.get("o3", ""),
        "pm10": detail.get("pm10", ""),
        "primarypollutant": "",
    }


def write_station_csv(rows: Sequence[Dict[str, str]], output_dir: Path, datatime: str) -> Path:
    hour = datatime[:10] if datatime else current_hour_datatime()[:10]
    day = hour[:8]
    year = hour[:4]
    out_file = output_dir / year / day[4:] / f"{hour}_st.csv"
    out_file.parent.mkdir(parents=True, exist_ok=True)

    sorted_rows = sorted(rows, key=lambda row: (row.get("city_code") or "999999999", row.get("stationcode", "")))
    with out_file.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=OUTPUT_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for row in sorted_rows:
            writer.writerow({column: row.get(column, "") for column in OUTPUT_COLUMNS})
    return out_file


def run_once(args: argparse.Namespace) -> Path:
    city_configs = load_city_configs(Path(args.city_code), limit=args.limit_cities)
    logger.info(f"CNEMC city configs loaded: {len(city_configs)}")

    cnemc_rows, stats = fetch_cnemc_stations(
        city_configs, timeout=args.timeout, retries=args.retries, workers=args.workers
    )
    logger.info(
        "CNEMC done: "
        f"station_rows={stats['station_rows']}, "
        f"success_city={stats['success_city']}/{stats['total_city']}, "
        f"empty_city={stats['empty_city']}, failed_city={stats['failed_city']}"
    )

    primary_ok = bool(cnemc_rows) and stats["success_rate"] >= args.min_success_rate
    supplement_targets = [] if args.no_supplement else load_supplement_targets(Path(args.supplement_cities))
    logger.info(f"weathercn supplement targets loaded: {len(supplement_targets)}")

    if primary_ok:
        datatime = select_datatime(cnemc_rows)
        output_rows = list(cnemc_rows)
        if supplement_targets:
            covered_city_names = [row.get("_area", "") for row in cnemc_rows]
            try:
                supplement_rows = build_weathercn_rows(
                    supplement_targets,
                    covered_city_names=covered_city_names,
                    datatime=datatime,
                    timeout=args.timeout,
                    retries=args.retries,
                    workers=args.supplement_workers,
                    force=args.force_supplement,
                )
            except Exception as exc:  # noqa: BLE001
                supplement_rows = []
                logger.warning(f"weathercn supplement failed; continuing with CNEMC rows only: {exc}")
            output_rows.extend(supplement_rows)
            logger.info(f"weathercn supplement rows={len(supplement_rows)}")
    else:
        logger.warning(
            "CNEMC is considered abnormal; using weathercn fallback only "
            f"(success_rate={stats['success_rate']:.2f}, station_rows={len(cnemc_rows)})"
        )
        datatime = current_hour_datatime()
        output_rows = build_weathercn_rows(
            supplement_targets,
            covered_city_names=[],
            datatime=datatime,
            timeout=args.timeout,
            retries=args.retries,
            workers=args.supplement_workers,
            force=True,
        )

    if not output_rows:
        raise RuntimeError("no station rows fetched from either source")

    # Internal helper field is useful for coverage matching but should not be written.
    for row in output_rows:
        row.pop("_area", None)

    out_file = write_station_csv(output_rows, Path(args.output_dir), datatime)
    logger.info(f"output file: {out_file}")
    logger.info(f"output rows: {len(output_rows)}")
    return out_file


def select_datatime(rows: Sequence[Dict[str, str]]) -> str:
    values = [row.get("datatime", "") for row in rows if row.get("datatime")]
    if not values:
        return current_hour_datatime()
    return Counter(values).most_common(1)[0][0]


def current_hour_datatime() -> str:
    now = datetime.now().replace(minute=0, second=0, microsecond=0)
    return now.strftime("%Y%m%d%H%M%S")


def format_timepoint(value: Any) -> str:
    text = clean_text(value)
    if not text:
        return current_hour_datatime()
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
        try:
            return datetime.strptime(text[:19], fmt).strftime("%Y%m%d%H%M%S")
        except ValueError:
            continue
    digits = re.sub(r"\D", "", text)
    if len(digits) >= 10:
        return (digits + "0" * 14)[:14]
    return current_hour_datatime()


def clean_text(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def format_number(value: Any, *, multiplier: float = 1.0) -> str:
    text = clean_text(value)
    if not text or text.upper() in {"NA", "N/A", "NULL", "NONE"} or text in {"—", "-", "--"}:
        return ""
    try:
        number = float(text) * multiplier
    except ValueError:
        return text
    if abs(number - round(number)) < 1e-9:
        return str(int(round(number)))
    return f"{number:g}"


def normalize_primary_pollutant(value: Any) -> str:
    text = clean_text(value)
    if not text or text.upper() in {"NA", "N/A", "NULL", "NONE"} or text in {"—", "-", "--"}:
        return ""
    found: List[str] = []
    pollutant_patterns = [
        (r"PM\s*2[._]?5|PM25", "pm25"),
        (r"PM\s*10", "pm10"),
        (r"\bSO\s*2\b|二氧化硫", "so2"),
        (r"\bNO\s*2\b|二氧化氮", "no2"),
        (r"\bO\s*3\b|臭氧", "o3"),
        (r"\bCO\b|一氧化碳", "co"),
    ]
    for pattern, normalized in pollutant_patterns:
        if re.search(pattern, text, flags=re.IGNORECASE):
            found.append(normalized)
    if found:
        return ",".join(dict.fromkeys(found))
    replacements = {
        "PM2.5": "pm25",
        "PM2_5": "pm25",
        "PM10": "pm10",
        "SO2": "so2",
        "NO2": "no2",
        "O3": "o3",
        "CO": "co",
    }
    for raw, normalized in replacements.items():
        text = re.sub(re.escape(raw), normalized, text, flags=re.IGNORECASE)
    return text.lower().replace(" ", "")


def normalize_city_name(value: Any) -> str:
    text = re.sub(r"\s+", "", clean_text(value))
    for suffix in ("特别行政区", "自治州", "地区", "自治县", "市", "县", "区", "盟"):
        if text.endswith(suffix) and len(text) > len(suffix):
            text = text[: -len(suffix)]
            break
    return text


def parse_bool(value: Any) -> bool:
    return clean_text(value).lower() not in {"0", "false", "no", "n", "否", "停用"}


def sleep_until_next_run(run_minute: int) -> None:
    now = datetime.now()
    target = now.replace(minute=run_minute, second=0, microsecond=0)
    if target <= now:
        target += timedelta(hours=1)
    seconds = max(0.0, (target - now).total_seconds())
    logger.info(f"next run: {target:%Y-%m-%d %H:%M:%S}, sleep_seconds={int(seconds)}")
    time.sleep(seconds)


def run_daemon(args: argparse.Namespace) -> None:
    logger.info(f"daemon mode enabled; run minute={args.run_minute}")
    while True:
        sleep_until_next_run(args.run_minute)
        try:
            run_once(args)
        except Exception as exc:  # noqa: BLE001
            logger.exception(f"hourly run failed: {exc}")


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    setup_logging(args.log_file)
    try:
        if args.daemon:
            run_daemon(args)
        else:
            run_once(args)
        return 0
    except KeyboardInterrupt:
        logger.warning("interrupted")
        return 130
    except Exception as exc:  # noqa: BLE001
        logger.exception(f"run failed: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
