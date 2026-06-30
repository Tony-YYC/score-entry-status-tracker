#!/usr/bin/env python3
"""Fetch all course records from the SJTU paginated course-data endpoint."""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode

import requests


DEFAULT_CURL_FILE = Path("codex-input/course_data_fetch.sh")
DEFAULT_OUTPUT_FILE = Path("course_data.json")
DEFAULT_PAGE_SIZE = 5000
DEFAULT_TIMEOUT = 30
DEFAULT_RETRIES = 3


def _extract_single(pattern: str, text: str, label: str) -> str:
    match = re.search(pattern, text, flags=re.S)
    if not match:
        raise ValueError(f"Could not find {label} in curl file")
    return match.group(1)


def _decode_shell_quoted(value: str) -> str:
    value = value.strip()
    if value.startswith("$'") and value.endswith("'"):
        return ast.literal_eval(value[1:])
    if value.startswith("'") and value.endswith("'"):
        return value[1:-1]
    if value.startswith('"') and value.endswith('"'):
        return ast.literal_eval(value)
    return value


def parse_curl_file(path: Path) -> tuple[str, dict[str, str], dict[str, str]]:
    """Parse the curl command captured from the browser devtools."""
    text = path.read_text(encoding="utf-8")

    url = _extract_single(r"curl\s+'([^']+)'", text, "request URL")

    headers: dict[str, str] = {}
    for raw_header in re.findall(r"-H\s+('(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\")", text):
        header = _decode_shell_quoted(raw_header)
        if ":" not in header:
            continue
        name, value = header.split(":", 1)
        headers[name.strip()] = value.strip()

    cookie_match = re.search(r"-b\s+(\$?'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\")", text, flags=re.S)
    if cookie_match:
        headers["Cookie"] = _decode_shell_quoted(cookie_match.group(1))

    raw_data = _extract_single(
        r"--data-raw\s+('(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\")",
        text,
        "form data",
    )
    form = dict(parse_qsl(_decode_shell_quoted(raw_data), keep_blank_values=True))

    return url, headers, form


def fetch_page(
    session: requests.Session,
    url: str,
    headers: dict[str, str],
    base_form: dict[str, str],
    page: int,
    page_size: int,
    timeout: int,
    retries: int,
) -> dict[str, Any]:
    form = dict(base_form)
    form["queryModel.currentPage"] = str(page)
    form["queryModel.showCount"] = str(page_size)
    form["nd"] = str(int(time.time() * 1000))

    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = session.post(url, headers=headers, data=urlencode(form), timeout=timeout)
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt == retries:
                break
            sleep_seconds = min(2**attempt, 10)
            print(
                f"Page {page} failed on attempt {attempt}/{retries}: {exc}; "
                f"retrying in {sleep_seconds}s",
                file=sys.stderr,
            )
            time.sleep(sleep_seconds)

    raise RuntimeError(f"Failed to fetch page {page}") from last_error


def atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_suffix(path.suffix + ".tmp")
    with temp_path.open("w", encoding="utf-8") as file:
        json.dump(payload, file, ensure_ascii=False, indent=2)
        file.write("\n")
    temp_path.replace(path)


def fetch_all_courses(args: argparse.Namespace) -> dict[str, Any]:
    url, headers, form = parse_curl_file(args.curl_file)

    all_items: list[dict[str, Any]] = []
    metadata: dict[str, Any] = {}

    with requests.Session() as session:
        page = 1
        while True:
            data = fetch_page(
                session=session,
                url=url,
                headers=headers,
                base_form=form,
                page=page,
                page_size=args.page_size,
                timeout=args.timeout,
                retries=args.retries,
            )

            items = data.get("items")
            if not isinstance(items, list):
                raise RuntimeError(f"Page {page} response does not contain an items list")

            if page == 1:
                metadata = {key: value for key, value in data.items() if key != "items"}

            all_items.extend(items)

            total_count = int(data.get("totalCount") or data.get("totalResult") or data.get("totalresult") or 0)
            total_page = int(data.get("totalPage") or 0)
            print(
                f"Fetched page {page}"
                f"{f'/{total_page}' if total_page else ''}: "
                f"{len(items)} items, {len(all_items)}/{total_count or '?'} total",
                flush=True,
            )

            if args.max_pages and page >= args.max_pages:
                break
            if not items:
                break
            if total_page and page >= total_page:
                break
            if total_count and len(all_items) >= total_count:
                break

            page += 1

    return {
        "items": all_items,
        "metadata": {
            **metadata,
            "fetchedAt": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "fetchedCount": len(all_items),
            "pageSize": args.page_size,
            "source": str(args.curl_file),
        },
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curl-file", type=Path, default=DEFAULT_CURL_FILE)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT_FILE)
    parser.add_argument("--page-size", type=int, default=DEFAULT_PAGE_SIZE)
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT)
    parser.add_argument("--retries", type=int, default=DEFAULT_RETRIES)
    parser.add_argument("--max-pages", type=int, default=0, help="Debug limit; 0 means fetch all pages")
    return parser


def main() -> int:
    args = build_parser().parse_args()

    if args.page_size <= 0:
        raise SystemExit("--page-size must be positive")
    if not args.curl_file.exists():
        raise SystemExit(f"Curl file not found: {args.curl_file}")

    payload = fetch_all_courses(args)
    atomic_write_json(args.output, payload)
    print(f"Wrote {len(payload['items'])} courses to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
