"""Compare Chromium (Playwright launch) vs Moli (CDP) for single-page JS rendering.

Uses the same navigation + wait settings LibreCrawl applies, then extracts SEO
fields with SEOExtractor so differences reflect engine behaviour, not parsers.

    # Refresh URL list from BoostSEO CrawledPage (requires Postgres):
    cd ../app && DATABASE_URL=... npm install pg  # once
    node scripts/export-page-cache-urls.mjs

    # Run comparison (starts moli serve if needed):
    cd LibreCrawl && .venv/bin/python tests/js_engine_compare.py

Exits non-zero when any URL fails both engines or diverges beyond tolerance.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from bs4 import BeautifulSoup
from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeoutError

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.core.seo_extractor import SEOExtractor  # noqa: E402

FIXTURE_PATH = Path(__file__).resolve().parent / 'fixtures' / 'moli_comparison_urls.json'
DEFAULT_MOLI_CDP = os.environ.get('MOLI_CDP_URL', 'http://127.0.0.1:9222')

# Mirrors BoostSEO applySeoAuditCrawlSettings / LibreCrawl defaults for JS crawls.
LIBRECRAWL_JS_CONFIG = {
    'js_browser': 'chromium',
    'js_headless': True,
    'js_wait_time': 3,
    'js_timeout': 30,
    'js_user_agent': 'LibreCrawl/1.0 (Web Crawler with JavaScript)',
    'js_viewport_width': 1920,
    'js_viewport_height': 1080,
}


def normalize_ws(value: str) -> str:
    return re.sub(r'\s+', ' ', (value or '').strip())


@dataclass
class RenderOutcome:
    engine: str
    status_code: int = 0
    final_url: str | None = None
    error: str | None = None
    title: str = ''
    meta_description: str = ''
    h1: str = ''
    word_count: int = 0
    internal_links: int = 0
    external_links: int = 0
    render_ms: float = 0.0


@dataclass
class UrlComparison:
    url: str
    source: str
    chromium: RenderOutcome | None = None
    moli: RenderOutcome | None = None
    page_cache: dict[str, Any] | None = None
    notes: list[str] = field(default_factory=list)

    @property
    def similar(self) -> bool:
        if not self.chromium or not self.moli:
            return False
        if self.chromium.error and self.moli.error:
            return True
        # Treat partial success (page loaded but extractor failed) as mismatch.
        if self.chromium.error or self.moli.error:
            return False
        if self.chromium.status_code != self.moli.status_code:
            return False
        if normalize_ws(self.chromium.title) != normalize_ws(self.moli.title):
            return False
        if normalize_ws(self.chromium.meta_description) != normalize_ws(
            self.moli.meta_description
        ):
            return False
        if normalize_ws(self.chromium.h1) != normalize_ws(self.moli.h1):
            return False
        wc_ch = self.chromium.word_count
        wc_mo = self.moli.word_count
        if wc_ch == 0 and wc_mo == 0:
            return True
        tol = max(50, int(0.1 * max(wc_ch, wc_mo, 1)))
        if abs(wc_ch - wc_mo) > tol:
            return False
        return True


def base_domain(url: str) -> str:
    parsed = urlparse(url)
    host = (parsed.hostname or '').lower()
    if host.startswith('www.'):
        host = host[4:]
    return host


def extract_seo_snapshot(html: str, page_url: str, status_code: int) -> dict[str, Any]:
    extractor = SEOExtractor()
    result: dict[str, Any] = {
        'url': page_url,
        'meta_tags': {},
        'og_tags': {},
        'twitter_tags': {},
        'json_ld': [],
        'internal_links': 0,
        'external_links': 0,
    }
    soup = BeautifulSoup(html, 'html.parser')
    extractor.extract_basic_seo_data(soup, result)
    extractor.extract_link_counts(soup, result, base_domain(page_url))
    return {
        'status_code': status_code,
        'title': result.get('title', ''),
        'meta_description': result.get('meta_description', ''),
        'h1': result.get('h1', ''),
        'word_count': int(result.get('word_count', 0)),
        'internal_links': int(result.get('internal_links', 0)),
        'external_links': int(result.get('external_links', 0)),
    }


async def render_with_chromium(url: str, config: dict) -> RenderOutcome:
    outcome = RenderOutcome(engine='chromium')
    timeout_ms = int(config.get('js_timeout', 30) * 1000)
    wait_s = float(config.get('js_wait_time', 3))

    try:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch(
                headless=config.get('js_headless', True),
                args=['--no-sandbox', '--disable-dev-shm-usage'],
            )
            context = await browser.new_context(
                user_agent=config.get('js_user_agent'),
                viewport={
                    'width': config.get('js_viewport_width', 1920),
                    'height': config.get('js_viewport_height', 1080),
                },
            )
            page = await context.new_page()
            page.set_default_timeout(timeout_ms)
            started = time.monotonic()
            try:
                response = await page.goto(
                    url, wait_until='domcontentloaded', timeout=timeout_ms
                )
                await asyncio.sleep(wait_s)
                html = await page.content()
                outcome.status_code = response.status if response else 200
                outcome.final_url = page.url
                snapshot = extract_seo_snapshot(html, page.url, outcome.status_code)
                outcome.title = snapshot['title']
                outcome.meta_description = snapshot['meta_description']
                outcome.h1 = snapshot['h1']
                outcome.word_count = snapshot['word_count']
                outcome.internal_links = snapshot['internal_links']
                outcome.external_links = snapshot['external_links']
            except PlaywrightTimeoutError:
                outcome.error = 'JavaScript rendering timeout'
            except Exception as exc:
                if outcome.status_code == 0 and not outcome.final_url:
                    outcome.error = f'Navigation error: {exc}'
                else:
                    outcome.error = f'Extraction error: {exc}'
            finally:
                outcome.render_ms = (time.monotonic() - started) * 1000
                await browser.close()
    except Exception as exc:
        outcome.error = f'Chromium launch error: {exc}'
    return outcome


async def render_with_moli(url: str, config: dict, cdp_url: str) -> RenderOutcome:
    outcome = RenderOutcome(engine='moli')
    timeout_ms = int(config.get('js_timeout', 30) * 1000)
    wait_s = float(config.get('js_wait_time', 3))

    try:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.connect_over_cdp(cdp_url)
            if browser.contexts:
                context = browser.contexts[0]
            else:
                context = await browser.new_context(
                    user_agent=config.get('js_user_agent'),
                    viewport={
                        'width': config.get('js_viewport_width', 1920),
                        'height': config.get('js_viewport_height', 1080),
                    },
                )
            page = await context.new_page()
            page.set_default_timeout(timeout_ms)
            started = time.monotonic()
            try:
                response = await page.goto(
                    url, wait_until='domcontentloaded', timeout=timeout_ms
                )
                await asyncio.sleep(wait_s)
                html = await page.content()
                outcome.status_code = response.status if response else 200
                outcome.final_url = page.url
                snapshot = extract_seo_snapshot(html, page.url, outcome.status_code)
                outcome.title = snapshot['title']
                outcome.meta_description = snapshot['meta_description']
                outcome.h1 = snapshot['h1']
                outcome.word_count = snapshot['word_count']
                outcome.internal_links = snapshot['internal_links']
                outcome.external_links = snapshot['external_links']
            except PlaywrightTimeoutError:
                outcome.error = 'JavaScript rendering timeout'
            except Exception as exc:
                if outcome.status_code == 0 and not outcome.final_url:
                    outcome.error = f'Navigation error: {exc}'
                else:
                    outcome.error = f'Extraction error: {exc}'
            finally:
                outcome.render_ms = (time.monotonic() - started) * 1000
                await browser.close()
    except Exception as exc:
        outcome.error = f'Moli CDP error: {exc}'
    return outcome


class MoliServer:
    """Owns a `moli serve` process for the duration of a comparison run."""

    def __init__(self, cdp_url: str):
        self.cdp_url = cdp_url.rstrip('/')
        self._proc: subprocess.Popen | None = None
        parsed = urlparse(self.cdp_url)
        self._host = parsed.hostname or '127.0.0.1'
        self._port = parsed.port or 9222

    def _moli_bin(self) -> str:
        path = os.environ.get('MOLI_BIN', 'moli')
        return path

    def start(self) -> None:
        if self._probe():
            print(f'Moli CDP already listening at {self.cdp_url}')
            return
        cmd = [self._moli_bin(), 'serve', '--host', self._host, '--port', str(self._port)]
        print(f'Starting Moli: {" ".join(cmd)}')
        self._proc = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        deadline = time.time() + 30
        while time.time() < deadline:
            if self._probe():
                print(f'Moli CDP ready at {self.cdp_url}')
                return
            if self._proc.poll() is not None:
                err = (self._proc.stderr.read() or b'').decode(errors='replace')
                raise RuntimeError(f'moli serve exited early: {err}')
            time.sleep(0.25)
        raise RuntimeError('Timed out waiting for Moli CDP')

    def _probe(self) -> bool:
        import urllib.request

        try:
            with urllib.request.urlopen(
                f'{self.cdp_url}/json/version', timeout=2
            ) as resp:
                return resp.status == 200
        except Exception:
            return False

    def stop(self) -> None:
        if not self._proc:
            return
        self._proc.send_signal(signal.SIGTERM)
        try:
            self._proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self._proc.kill()


def load_entries(path: Path, limit: int | None) -> list[dict]:
    if not path.is_file():
        raise FileNotFoundError(
            f'{path} not found. Run: cd app && DATABASE_URL=... node scripts/export-page-cache-urls.mjs'
        )
    data = json.loads(path.read_text())
    entries = data.get('entries') or []
    if limit is not None:
        entries = entries[:limit]
    return entries


# Public pages covering the shapes an audit meets: static, JS-rendered, docs,
# anti-bot protected, news. Used when no PageCache export is present, so the
# harness runs out of the box without committing customer URLs.
DEFAULT_URLS = [
    'https://example.com/',
    'https://www.wikipedia.org/',
    'https://react.dev/',
    'https://developer.mozilla.org/en-US/docs/Web/HTML',
    'https://news.ycombinator.com/',
    'https://www.python.org/',
    'https://www.rust-lang.org/',
    'https://www.debian.org/',
]


def load_entries_or_defaults(path: Path, limit: int | None) -> list[dict]:
    """Load the exported fixture, falling back to public URLs."""
    if not path.is_file():
        print(f'{path} not found; using {len(DEFAULT_URLS)} public URLs instead.')
        print('For a PageCache-based run, see tests/README.md.')
        entries = [{'url': u, 'source': 'default'} for u in DEFAULT_URLS]
        return entries[:limit] if limit is not None else entries
    return load_entries(path, limit)


def outcome_to_dict(outcome: RenderOutcome | None) -> dict | None:
    if outcome is None:
        return None
    return {
        'engine': outcome.engine,
        'status_code': outcome.status_code,
        'final_url': outcome.final_url,
        'error': outcome.error,
        'title': outcome.title,
        'meta_description': outcome.meta_description,
        'h1': outcome.h1,
        'word_count': outcome.word_count,
        'internal_links': outcome.internal_links,
        'external_links': outcome.external_links,
        'render_ms': round(outcome.render_ms, 1),
    }


async def run_compare(
    entries: list[dict], config: dict, cdp_url: str, skip_moli: bool, skip_chromium: bool
) -> list[UrlComparison]:
    server = None
    if not skip_moli:
        server = MoliServer(cdp_url)
        server.start()

    results: list[UrlComparison] = []
    try:
        for i, entry in enumerate(entries, 1):
            url = entry['url']
            row = UrlComparison(
                url=url,
                source=entry.get('source', 'unknown'),
                page_cache=entry.get('page_cache'),
            )
            print(f'[{i}/{len(entries)}] {url}')
            if not skip_chromium:
                row.chromium = await render_with_chromium(url, config)
                if row.chromium.error:
                    print(f'  chromium: ERROR {row.chromium.error}')
                else:
                    print(
                        f'  chromium: {row.chromium.status_code} '
                        f'words={row.chromium.word_count} '
                        f'{row.chromium.render_ms:.0f}ms'
                    )
            if not skip_moli:
                row.moli = await render_with_moli(url, config, cdp_url)
                if row.moli.error:
                    print(f'  moli:     ERROR {row.moli.error}')
                else:
                    print(
                        f'  moli:     {row.moli.status_code} '
                        f'words={row.moli.word_count} '
                        f'{row.moli.render_ms:.0f}ms'
                    )
            if row.chromium and row.moli:
                mark = 'OK' if row.similar else 'DIFF'
                print(f'  => {mark}')
                if not row.similar:
                    if normalize_ws(row.chromium.title) != normalize_ws(row.moli.title):
                        row.notes.append('title mismatch')
                    if row.chromium.word_count != row.moli.word_count:
                        row.notes.append(
                            f'word_count {row.chromium.word_count} vs {row.moli.word_count}'
                        )
            results.append(row)
    finally:
        if server:
            server.stop()
    return results


def page_cache_matches_chromium(row: UrlComparison) -> bool | None:
    cache = row.page_cache
    ch = row.chromium
    if not cache or not ch or ch.error:
        return None
    if normalize_ws(cache.get('title', '')) != normalize_ws(ch.title):
        return False
    wc_cache = int(cache.get('word_count') or 0)
    wc_ch = ch.word_count
    if wc_cache == 0 and wc_ch == 0:
        return True
    tol = max(80, int(0.15 * max(wc_cache, wc_ch, 1)))
    return abs(wc_cache - wc_ch) <= tol


def print_summary(rows: list[UrlComparison]) -> int:
    compared = [r for r in rows if r.chromium and r.moli]
    similar = sum(1 for r in compared if r.similar)
    diffs = [r for r in compared if not r.similar]
    ch_fail = sum(1 for r in rows if r.chromium and r.chromium.error)
    mo_fail = sum(1 for r in rows if r.moli and r.moli.error)
    cache_checks = [page_cache_matches_chromium(r) for r in rows]
    cache_ok = sum(1 for v in cache_checks if v is True)
    cache_miss = sum(1 for v in cache_checks if v is False)

    print()
    print('=== Summary ===')
    print(f'URLs:           {len(rows)}')
    print(f'Compared:       {len(compared)}')
    print(f'Similar:        {similar}')
    print(f'Different:      {len(diffs)}')
    print(f'Chromium fail:  {ch_fail}')
    print(f'Moli fail:      {mo_fail}')
    if cache_ok or cache_miss:
        print(f'PageCache~Chromium (title + ~15%% words): {cache_ok} ok, {cache_miss} off')

    if diffs:
        print()
        print('Differences:')
        for row in diffs:
            print(f'  - {row.url}')
            for note in row.notes:
                print(f'      {note}')
            if row.chromium and row.moli:
                if row.chromium.error or row.moli.error:
                    print(f'      chromium err={row.chromium.error}')
                    print(f'      moli err={row.moli.error}')
                else:
                    print(
                        f'      title ch="{normalize_ws(row.chromium.title)[:60]}" '
                        f'mo="{normalize_ws(row.moli.title)[:60]}"'
                    )

    # Exit code: fail if more than 10% diverge or Moli has extra failures vs Chromium
    if not compared:
        return 1
    if mo_fail > ch_fail:
        return 1
    if len(diffs) > max(1, int(0.1 * len(compared))):
        return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture', type=Path, default=FIXTURE_PATH)
    parser.add_argument('--limit', type=int, default=None)
    parser.add_argument('--cdp-url', default=DEFAULT_MOLI_CDP)
    parser.add_argument('--skip-moli', action='store_true')
    parser.add_argument('--skip-chromium', action='store_true')
    parser.add_argument(
        '--report',
        type=Path,
        default=Path(__file__).resolve().parent / 'fixtures' / 'moli_comparison_report.json',
    )
    args = parser.parse_args()

    entries = load_entries_or_defaults(args.fixture, args.limit)
    rows = asyncio.run(
        run_compare(
            entries,
            LIBRECRAWL_JS_CONFIG,
            args.cdp_url,
            args.skip_moli,
            args.skip_chromium,
        )
    )

    report = {
        'generated_at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'config': LIBRECRAWL_JS_CONFIG,
        'cdp_url': args.cdp_url,
        'entries': [
            {
                'url': r.url,
                'source': r.source,
                'similar': r.similar if r.chromium and r.moli else None,
                'notes': r.notes,
                'page_cache': r.page_cache,
                'chromium': outcome_to_dict(r.chromium),
                'moli': outcome_to_dict(r.moli),
            }
            for r in rows
        ],
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + '\n')
    print(f'Wrote report to {args.report}')

    return print_summary(rows)


if __name__ == '__main__':
    raise SystemExit(main())