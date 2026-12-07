"""Offline SIPP archive parsing helpers.

Extracted unchanged from the former Python collector to preserve ETL semantics.
This module parses saved HTML and computes identifiers; it performs no requests.
"""
from __future__ import annotations

import hashlib
import re
from datetime import date
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup


MONTHS = {"jan": 1, "januari": 1, "feb": 2, "februari": 2,
          "mar": 3, "maret": 3, "apr": 4, "april": 4, "mei": 5,
          "may": 5, "jun": 6, "juni": 6, "jul": 7, "juli": 7,
          "agu": 8, "agustus": 8, "aug": 8, "sep": 9, "september": 9,
          "okt": 10, "oktober": 10, "oct": 10, "nov": 11,
          "november": 11, "des": 12, "desember": 12, "dec": 12}

class ArchiveStop(RuntimeError):
    """Access, identity, parsing or coverage failure requiring an explicit gap."""

def digest(value):
    if isinstance(value, str):
        value = value.encode("utf-8")
    return hashlib.sha256(value).hexdigest()

def parse_date(value):
    match = re.search(r"\b(\d{1,2})\s+([A-Za-z]+)\.?\s+(\d{4})\b", value)
    if match and match[2].lower() in MONTHS:
        try:
            return date(int(match[3]), MONTHS[match[2].lower()], int(match[1])).isoformat()
        except ValueError:
            pass
    return None

def parse_listing(html, court_key, base):
    """Keep every source cell; do not discard criminal/military case formats."""
    soup = BeautifulSoup(html, "html.parser")
    rows, seen = [], set()
    for anchor in soup.select('a[href*="show_detil"]'):
        tr = anchor.find_parent("tr")
        cells = tr.find_all("td", recursive=False) if tr else []
        if len(cells) < 3:
            continue
        values = [cell.get_text(" ", strip=True) for cell in cells]
        number = values[1]
        if not number:
            raise ArchiveStop("listing_case_number_missing")
        case_id = digest(court_key + "\0" + number)
        if case_id in seen:
            continue
        seen.add(case_id)
        rows.append({"case_id": case_id, "court_key": court_key, "case_number": number,
                     "register_date": parse_date(values[2]), "source_cells": values,
                     "classification": values[3] if len(values) == 8 else None,
                     "listing_status": values[5] if len(values) == 8 else None,
                     "displayed_process_days_text": values[6] if len(values) == 8 else None,
                     "detail_url": urljoin(base, anchor["href"])})
    return rows

def visible_fragments(html, base):
    """Follow only read-only show_* loads attached to tabs actually visible."""
    soup = BeautifulSoup(html, "html.parser")
    visible = {a.get("href") for a in soup.select('a[href^="#tabs"]')}
    fragments = []
    pattern = r"\$\(\s*['\"](#[^'\"]+)['\"]\s*\)\s*\.load\(\s*['\"]([^'\"]+)['\"]"
    for target, url in re.findall(pattern, html):
        if target not in visible:
            continue
        full = urljoin(base, url)
        kind = re.search(r"/(show_[a-z0-9_]+)/", urlsplit(full).path, re.I)
        if kind and kind[1] != "show_detil":
            fragments.append({"tab_id": target, "kind": kind[1], "url": full})
    return list({(f["kind"], f["url"]): f for f in fragments}.values())
