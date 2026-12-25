#!/usr/bin/env python3
"""Download manga chapters from MangaDex according to a list in uuid.md."""

import argparse
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

BASE_URL = "https://api.mangadex.org"
PAGE_DELAY = 0.1       # pause per worker after each image
WORKERS = 8            # images downloaded at the same time
AT_HOME_DELAY = 1.6    # the /at-home/server endpoint allows about 40 requests/minute
MAX_ATTEMPTS = 4

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "mangadex-cli/2.0"})


class ProxyPool:
    """Optional proxy rotation, configured by proxy.yml."""

    def __init__(self, path: Path):
        self.urls, self.index, self.retry = [], 0, 2
        if not path.is_file():
            return
        import yaml

        cfg = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        scheme = "socks5h" if str(cfg.get("type", "http")).lower() == "socks5" else "http"
        self.retry = max(1, int(cfg.get("retry", 2)))
        for p in cfg.get("proxies", []):
            user, pwd = p.get("username"), p.get("password")
            auth = f"{user}:{pwd}@" if user and pwd else ""
            self.urls.append(f"{scheme}://{auth}{p['host']}:{p['port']}")
        self.apply()

    def apply(self):
        if self.urls:
            url = self.urls[self.index % len(self.urls)]
            SESSION.proxies.update({"http": url, "https": url})

    def rotate(self):
        self.index += 1
        self.apply()


PROXIES: ProxyPool


def request(url: str, params=None, timeout: int = 30) -> requests.Response:
    """GET with retries, rate-limit handling and proxy rotation."""
    attempts = max(MAX_ATTEMPTS, PROXIES.retry * len(PROXIES.urls))
    error = ""
    for attempt in range(1, attempts + 1):
        wait = min(2 ** attempt, 30)
        try:
            r = SESSION.get(url, params=params, timeout=timeout)
            if r.status_code == 200:
                return r
            error = f"HTTP {r.status_code}"
            if r.status_code == 404:
                break
            if r.status_code == 429:
                reset = r.headers.get("X-RateLimit-Retry-After")  # unix timestamp
                if reset:
                    wait = max(1, int(reset) - int(time.time()) + 1)
        except requests.RequestException as e:
            error = type(e).__name__  # the full text could contain proxy credentials
        if attempt < attempts:
            print(f"  {error}, retrying in {wait}s ({attempt}/{attempts})")
            if PROXIES.urls and attempt % PROXIES.retry == 0:
                PROXIES.rotate()
            time.sleep(wait)
    raise RuntimeError(f"Request failed ({error}): {url}")


# ---------------------------------------------------------------- uuid.md

def split_list(value: str) -> list[str]:
    return [v.strip() for v in value.strip().strip("<>").split("/") if v.strip()]


def parse_chapter_spec(value: str):
    """'all' -> None, '1-10, 15' -> [(1.0, 10.0), (15.0, 15.0)]."""
    value = value.strip().strip("<>").lower()
    if value == "all":
        return None
    ranges = []
    for part in value.split(","):
        match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*(?:-\s*(\d+(?:\.\d+)?))?\s*", part)
        if not match:
            raise ValueError(f"invalid chapter value: '{part.strip()}'")
        start = float(match[1])
        end = float(match[2] or match[1])
        ranges.append((min(start, end), max(start, end)))
    return ranges


def parse_list(path: Path) -> list[dict]:
    text = path.read_text(encoding="utf-8-sig")
    text = re.sub(r"<!--.*?-->", "", text, flags=re.DOTALL)  # drop comments
    entries = []

    for number, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        if line.startswith("#"):
            entries.append({"name": line.lstrip("#").strip(), "uuid": None,
                            "chapters": None, "groups": [], "users": [], "languages": ["vi"]})
            continue
        if not line.startswith("-") or not entries:
            sys.exit(f"{path}:{number}: unexpected line: {line}")

        entry = entries[-1]
        body = line.lstrip("-").strip()
        key, _, value = body.partition(" ")
        key = key.lower().rstrip(":")
        uuid = re.search(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
                         body, re.IGNORECASE)
        try:
            if key in ("chap", "chapter"):
                entry["chapters"] = parse_chapter_spec(value)
            elif key == "group":
                entry["groups"] = split_list(value)
            elif key == "user":
                entry["users"] = split_list(value)
            elif key in ("language", "lang"):
                entry["languages"] = split_list(value) or ["vi"]
            elif uuid:
                entry["uuid"] = uuid[0].lower()
            else:
                raise ValueError(f"unknown option: {body}")
        except ValueError as e:
            sys.exit(f"{path}:{number}: {e}")

    for entry in entries:
        if not entry["name"] or not entry["uuid"]:
            sys.exit(f"{path}: entry '{entry['name']}' needs both a name and a UUID")
    return entries


# ---------------------------------------------------------------- MangaDex

def get_chapters(uuid: str, language: str) -> list[dict]:
    chapters, offset, limit = [], 0, 100
    while True:
        data = request(f"{BASE_URL}/chapter", params={
            "manga": uuid,
            "translatedLanguage[]": language,
            "order[chapter]": "asc",
            "limit": limit,
            "offset": offset,
            "includes[]": ["scanlation_group", "user"],
        }).json()
        chapters.extend(data["data"])
        offset += limit
        if offset >= data["total"]:
            return chapters
        time.sleep(0.3)


def group_names(chapter: dict) -> list[str]:
    return [r.get("attributes", {}).get("name", "")
            for r in chapter.get("relationships", [])
            if r.get("type") == "scanlation_group"]


def uploader_name(chapter: dict) -> str:
    return next((r.get("attributes", {}).get("username", "")
                 for r in chapter.get("relationships", [])
                 if r.get("type") == "user"), "")


def chapter_key(chapter: dict) -> str:
    return chapter["attributes"].get("chapter") or f"oneshot_{chapter['id'][:8]}"


def to_number(value: str):
    try:
        return float(value)
    except ValueError:
        return None


def in_ranges(chapter: dict, ranges) -> bool:
    if ranges is None:
        return True
    number = to_number(chapter["attributes"].get("chapter") or "")
    return number is not None and any(a <= number <= b for a, b in ranges)


def select_chapters(entry: dict) -> list[dict]:
    """Pick one version of each chapter.

    Languages listed first have priority, then listed groups, then listed
    uploaders. With neither a group nor a user line, the group with the most
    chapters is preferred.
    """
    groups = [g.casefold() for g in entry["groups"]]
    users = [u.casefold() for u in entry["users"]]
    picked, skipped = {}, {}

    for language in entry["languages"]:
        chapters = [c for c in get_chapters(entry["uuid"], language)
                    if not c["attributes"].get("externalUrl")  # hosted elsewhere
                    and c["attributes"].get("pages", 0) > 0
                    and in_ranges(c, entry["chapters"])]

        counts = {}
        for c in chapters:
            for name in group_names(c):
                counts[name] = counts.get(name, 0) + 1

        def rank(c):
            names = group_names(c)
            by_group = [groups.index(n.casefold()) for n in names
                        if n.casefold() in groups]
            most = -max((counts[n] for n in names), default=0)
            if by_group:
                return (0, min(by_group), most)
            uploader = uploader_name(c).casefold()
            if uploader in users:
                return (1, users.index(uploader), most)
            return (2, 0, most)

        for c in sorted(chapters, key=rank):
            if (groups or users) and rank(c)[0] == 2:
                source = (f"group: {', '.join(group_names(c)) or 'none'}, "
                          f"user: {uploader_name(c) or 'unknown'}, {language}")
                skipped.setdefault(chapter_key(c), set()).add(source)
            else:
                picked.setdefault(chapter_key(c), c)

    # Show what to add to uuid.md for chapters that no listed source has
    for key, sources in skipped.items():
        if key not in picked:
            print(f"  Skipped chap {key}, available from: {'; '.join(sorted(sources))}")

    def order(key):
        number = to_number(key)
        return (number is None, number or 0, key)

    return [picked[k] for k in sorted(picked, key=order)]


# ---------------------------------------------------------------- download

def safe_name(name: str) -> str:
    """Remove characters that are invalid on Windows or in GitHub artifacts."""
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]', "-", name).strip(" .") or "untitled"


def download_file(url: str, path: Path):
    if path.is_file() and path.stat().st_size > 0:
        return
    content = request(url).content
    part = path.with_name(path.name + ".part")
    part.write_bytes(content)
    part.replace(path)  # a partial file is never mistaken for a finished one
    time.sleep(PAGE_DELAY)


def download_chapter(chapter: dict, manga_dir: Path, credit_pages: int) -> int:
    folder = manga_dir / safe_name(f"chap_{chapter_key(chapter)}")
    folder.mkdir(parents=True, exist_ok=True)

    time.sleep(AT_HOME_DELAY)
    data = request(f"{BASE_URL}/at-home/server/{chapter['id']}").json()
    files = data["chapter"]["data"]
    base = f"{data['baseUrl']}/data/{data['chapter']['hash']}"

    first_credit = len(files) - min(credit_pages, len(files))
    def fetch(page) -> int:
        i, name = page
        target = folder / "credit" if i >= first_credit else folder
        target.mkdir(exist_ok=True)
        ext = os.path.splitext(name)[1]
        try:
            download_file(f"{base}/{name}", target / f"{i + 1:03d}{ext}")
            return 0
        except (RuntimeError, OSError) as e:
            print(f"  FAILED page {i + 1}: {e}")
            return 1

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        errors = sum(pool.map(fetch, enumerate(files)))

    groups = ", ".join(group_names(chapter)) or "unknown group"
    print(f"  chap {chapter_key(chapter)} [{groups}]: "
          f"{len(files) - errors}/{len(files)} pages")
    return errors


def main():
    global PROXIES
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", default="uuid.md", type=Path)
    parser.add_argument("--output", default="input", type=Path)
    parser.add_argument("--proxy", default="proxy.yml", type=Path)
    parser.add_argument("--credit-pages", default=1, type=int,
                        help="last N pages go to credit/ (0 = keep all together)")
    parser.add_argument("--max-minutes", default=0, type=int,
                        help="stop cleanly after this long (0 = no limit)")
    args = parser.parse_args()

    PROXIES = ProxyPool(args.proxy)
    entries = parse_list(args.list)
    if not entries:
        sys.exit(f"Nothing to download: add a manga to {args.list}")

    deadline = time.monotonic() + args.max_minutes * 60 if args.max_minutes else None
    failures = 0

    for entry in entries:
        print(f"\n=== {entry['name']} ===")
        try:
            chapters = select_chapters(entry)
        except RuntimeError as e:
            print(f"  {e}")
            failures += 1
            continue
        if not chapters:
            print("  No matching chapters.")
            failures += 1
            continue

        print(f"  {len(chapters)} chapter(s) to download")
        for chapter in chapters:
            if deadline and time.monotonic() > deadline:
                print(f"Time limit reached before '{entry['name']}' "
                      f"chap {chapter_key(chapter)}.")
                sys.exit(1)
            try:
                failures += download_chapter(
                    chapter, args.output / safe_name(entry["name"]),
                    max(0, args.credit_pages))
            except (RuntimeError, OSError) as e:
                print(f"  chap {chapter_key(chapter)} FAILED: {e}")
                failures += 1

    print(f"\nDone with {failures} error(s).")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()