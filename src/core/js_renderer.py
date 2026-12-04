"""JavaScript rendering handler.

Two engines are supported:

  * ``moli``     - the bundled Moli headless browser (``js_browser = 'moli'``,
                   the default). Moli runs as a sidecar process
                   (``moli serve``) and we attach to it over CDP, so no
                   Chromium install is needed.
  * ``chromium`` / ``firefox`` / ``webkit`` - Playwright's own browsers. These
                   must be selected explicitly. If Moli is configured but
                   cannot start, the crawl fails rather than silently switching
                   engines, unless ``LIBRECRAWL_JS_FALLBACK_CHROMIUM=1`` is set.

Both paths expose the same ``render_page`` contract
``(html, status_code, error, final_url, timing)`` so the crawler does not need
to know which engine produced a page.
"""
import asyncio
import os
import re
import shutil
import subprocess
import threading
import time
from queue import Queue

from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeoutError
from urllib.parse import urlparse

# Moli ships one binary for every protocol (CDP / WebDriver / WebDriver BiDi).
MOLI_BROWSER = 'moli'

# Where the bundled binary lives. Dockerfile installs it to /usr/local/bin;
# the installer used in local dev puts it in ~/.local/bin.
MOLI_BINARY_CANDIDATES = (
    '/usr/local/bin/moli',
    '/usr/bin/moli',
    os.path.expanduser('~/.local/bin/moli'),
)

def terminate_process(proc, timeout=10):
    """Stop a subprocess politely, then forcefully."""
    if proc is None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
        except Exception:
            pass
    except Exception:
        pass


def find_moli_binary():
    """Return the path to the Moli binary, or None when it is not installed."""
    explicit = os.environ.get('MOLI_BIN')
    if explicit:
        return explicit if os.path.isfile(explicit) and os.access(explicit, os.X_OK) else None
    on_path = shutil.which('moli')
    if on_path:
        return on_path
    for candidate in MOLI_BINARY_CANDIDATES:
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


class MoliServer:
    """Owns one ``moli serve`` process and the CDP endpoint it exposes.

    One process per crawl (i.e. per ``JavaScriptRenderer``) is deliberate:
    Moli keeps cookies and storage per browser context, but sharing a single
    process across tenants would still couple their lifetimes. A per-crawl
    sidecar with an ephemeral port gives each crawl its own browser.
    """

    def __init__(self, binary, host='127.0.0.1', port=0, ca_cert=None, extra_args=None,
                 resources=None):
        self.binary = binary
        self.host = host
        # 0 means "pick a free port at start time", not Moli's --port 0.
        self.port = port
        self.ca_cert = ca_cert
        self.extra_args = list(extra_args or [])
        # None = use the MOLI_RESOURCES env default; otherwise 'all' | 'none' |
        # 'image' | raw flags. Lets one-shot callers pick a profile per request.
        self.resources = resources
        self.process = None
        self.cdp_url = None
        self._lines = Queue()
        # Rolling buffer of raw output, used in error messages when Moli fails
        # to start (its logs explain why: missing lib, bad flag, TLS, etc.).
        self._last_lines = []

    def _command(self):
        cmd = [self.binary, 'serve', '--host', self.host, '--port', str(self.port)]

        # Resource policy.
        #
        # Moli is DOM-first: HTML is always parsed, CSS is always loaded (the
        # cascade is what makes computed styles and hidden-content detection
        # correct), but images/fonts/media are opt-in. Chromium loads every
        # resource family, so --resource is the setting that makes a Moli crawl
        # equivalent to the Playwright crawl it replaced. Audits then see
        # lazy-ish image swaps, CSS background images, icon fonts and media
        # elements the same way Chrome does.
        #
        # Measured cost vs a DOM-only Moli: ~1.5s -> ~2.1s median page time and
        # ~124MiB -> ~175MiB peak RSS on a 7-page sample. The worst case seen
        # was one asset-heavy page at 5.6s instead of 1.5s, so MOLI_RESOURCES
        # exists to trade fidelity back for speed on constrained hosts:
        #   all (default) | none | image | any moli flags, e.g. "--image --font"
        resources = (self.resources if self.resources is not None
                     else os.environ.get('MOLI_RESOURCES', 'all')).strip()
        if resources and resources.lower() not in ('none', 'off', '0', 'false'):
            if resources.lower() in ('all', 'resource', 'full'):
                cmd.append('--resource')
            else:
                # Bare family names ("image", "image,font") map to Moli's own
                # switches; anything already starting with '-' passes through
                # verbatim so arbitrary Moli flags remain usable.
                for token in resources.replace(',', ' ').split():
                    token = token.lower()
                    cmd.append(token if token.startswith('-') else f'--{token}')

        # Point Moli at a real CA bundle when we know one. Moli verifies TLS
        # with libcurl rather than the OS/browser trust store, so on slim
        # images the default can be an empty or stale store.
        ca_cert = self.ca_cert or os.environ.get('MOLI_CA_CERT')
        if ca_cert:
            if os.path.isfile(ca_cert):
                cmd += ['--ca-cert', ca_cert]
            else:
                print(f"Moli: CA bundle {ca_cert} not found, using Moli's default trust store")
        elif os.path.isfile('/etc/ssl/certs/ca-certificates.crt'):
            cmd += ['--ca-cert', '/etc/ssl/certs/ca-certificates.crt']

        extra = os.environ.get('MOLI_EXTRA_ARGS', '').strip()
        if extra:
            cmd += extra.split()
        cmd += self.extra_args
        return cmd

    @staticmethod
    def _free_port():
        """Ask the OS for a currently unused loopback port.

        Moli supports ``--port 0``, but then only its log line names the chosen
        port, and when that line goes missing the process is unusable. Picking a
        free port up front keeps the endpoint known and probeable.
        """
        import socket

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(('127.0.0.1', 0))
            return sock.getsockname()[1]

    def start(self, timeout=30):
        # Resolve the port before building the command: probing needs to know it.
        if not self.port:
            self.port = self._free_port()

        cmd = self._command()
        print(f"Starting Moli: {' '.join(cmd)}")
        # Capture both streams: Moli logs its listen address to stderr on a
        # terminal but to stdout when it detects a non-tty (a container), so
        # discarding stdout lost the only signal. Lines are still drained for
        # diagnostics; readiness is decided by probing the port below.
        self.process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        threading.Thread(target=self._drain_stream, args=(self.process.stderr,), daemon=True).start()
        threading.Thread(target=self._drain_stream, args=(self.process.stdout,), daemon=True).start()

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(
                    f'moli serve exited with code {self.process.returncode}: {self._recent_output()}'
                )
            # The listen line only names the port; probing proves the CDP
            # endpoint actually answers, which is what we need.
            cdp_url = self._probe_cdp()
            if cdp_url:
                self.cdp_url = cdp_url
                print(f'Moli CDP ready at {self.cdp_url}')
                return self.cdp_url
            time.sleep(0.15)
        self.stop()
        raise RuntimeError(
            f'moli serve did not become reachable within {timeout}s on port {self.port}: '
            f'{self._recent_output()}'
        )

    def _recent_output(self, limit=6):
        """Last few output lines, for the error message."""
        lines = list(self._last_lines)[-limit:]
        return ' | '.join(line.strip() for line in lines if line.strip()) or '(no output)'

    def _probe_cdp(self):
        """Return the CDP URL when the endpoint answers, else None."""
        import urllib.request

        try:
            with urllib.request.urlopen(
                f'http://{self.host}:{self.port}/json/version', timeout=1
            ) as resp:
                if resp.status == 200:
                    return f'http://{self.host}:{self.port}'
        except Exception:
            return None
        return None

    def _drain_stream(self, stream):
        try:
            for line in stream:
                self._last_lines.append(line)
                del self._last_lines[:-50]
                self._lines.put(line)
                if os.environ.get('MOLI_LOG') == '1':
                    print(f'[moli] {line.rstrip()}')
        except Exception:
            pass

    def _drain_stderr(self):
        try:
            for line in self.process.stderr:
                self._lines.put(line)
                if os.environ.get('MOLI_LOG') == '1':
                    print(f'[moli] {line.rstrip()}')
        except Exception:
            pass

    def stop(self):
        terminate_process(self.process)
        self.process = None
        self.cdp_url = None


class JavaScriptRenderer:
    """Handles JavaScript rendering for dynamic content"""

    def __init__(self, config):
        self.config = config
        self.playwright = None
        self.browser = None
        self.page_pool = []
        self.pool_lock = threading.Lock()
        self.engine = None
        self.moli_server = None

    async def initialize(self):
        """Initialize the browser and page pool"""
        try:
            browser_type = self.config.get('js_browser', MOLI_BROWSER).lower()
            headless = self.config.get('js_headless', True)

            print("Starting Playwright client...")
            self.playwright = await async_playwright().start()

            if browser_type == MOLI_BROWSER:
                try:
                    await self._initialize_moli()
                except Exception as e:
                    # Chromium stays bundled in the image as an escape hatch,
                    # but it is heavy (hundreds of MiB vs ~90 MiB) and must not
                    # start on its own: a crawl silently switching engines
                    # makes results and memory use unpredictable. Opt in with
                    # LIBRECRAWL_JS_FALLBACK_CHROMIUM=1.
                    await self._stop_moli()
                    self.engine = None
                    if os.environ.get('LIBRECRAWL_JS_FALLBACK_CHROMIUM') != '1':
                        raise RuntimeError(
                            f'Moli is the configured JavaScript engine but could not start: {e}. '
                            'Install the moli binary (bundled in the Docker image) or set '
                            'LIBRECRAWL_JS_FALLBACK_CHROMIUM=1 to use the bundled Chromium instead.'
                        )
                    print(f"Moli unavailable ({e}); LIBRECRAWL_JS_FALLBACK_CHROMIUM=1, using Chromium")
                    browser_type = 'chromium'

            if self.engine != MOLI_BROWSER:
                if browser_type == 'firefox':
                    self.browser = await self.playwright.firefox.launch(headless=headless)
                elif browser_type == 'webkit':
                    self.browser = await self.playwright.webkit.launch(headless=headless)
                else:  # Default to chromium
                    args = ['--no-sandbox', '--disable-dev-shm-usage'] if headless else []
                    self.browser = await self.playwright.chromium.launch(headless=headless, args=args)
                self.engine = 'chromium'

            await self._build_page_pool()

            print(f"JavaScript rendering initialized with {len(self.page_pool)} "
                  f"pages on {self.engine}")

        except Exception as e:
            print(f"Failed to initialize JavaScript rendering: {e}")
            await self.cleanup()
            raise

    async def _initialize_moli(self):
        binary = find_moli_binary()
        if not binary:
            raise RuntimeError(
                'moli binary not found (set MOLI_BIN or install it to /usr/local/bin)'
            )
        port = int(os.environ.get('MOLI_PORT', '0') or 0)
        self.moli_server = MoliServer(binary, port=port)
        cdp_url = self.moli_server.start()
        # connect_over_cdp works because Moli serves CDP on the same endpoint.
        self.browser = await self.playwright.chromium.connect_over_cdp(cdp_url)
        self.engine = MOLI_BROWSER

    async def _build_page_pool(self):
        """Create one context+page per concurrent slot.

        Per-page contexts (rather than one shared context) keep cookies and
        localStorage from leaking between concurrently crawled URLs.
        """
        max_pages = self.config.get('js_max_concurrent_pages', 3)
        user_agent = self.config.get('js_user_agent', 'LibreCrawl/1.0 (Web Crawler with JavaScript)')
        viewport = {
            'width': self.config.get('js_viewport_width', 1920),
            'height': self.config.get('js_viewport_height', 1080),
        }
        for _ in range(max_pages):
            context = await self.browser.new_context(user_agent=user_agent, viewport=viewport)
            page = await context.new_page()
            page.set_default_timeout(self.config.get('js_timeout', 30) * 1000)
            self.page_pool.append(page)

    async def cleanup(self):
        """Clean up browser and sidecar resources"""
        try:
            if self.page_pool:
                for page in self.page_pool:
                    try:
                        await page.context.close()
                    except Exception:
                        pass
                self.page_pool.clear()

            if self.browser:
                await self.browser.close()
                self.browser = None

            await self._stop_moli()

            if self.playwright:
                await self.playwright.stop()
                self.playwright = None

            print("JavaScript rendering resources cleaned up")

        except Exception as e:
            print(f"Error during JavaScript cleanup: {e}")

    async def _stop_moli(self):
        if self.moli_server:
            self.moli_server.stop()
            self.moli_server = None

    async def get_page(self):
        """Get an available page from the pool"""
        with self.pool_lock:
            if self.page_pool:
                return self.page_pool.pop()
        return None

    async def return_page(self, page):
        """Return a page to the pool"""
        with self.pool_lock:
            self.page_pool.append(page)

    @staticmethod
    def _response_ms(response, navigation_ms, response_event_ms=None):
        """How long the server actually took to start answering.

        This value feeds the 'Slow Response Time' issue (thresholds 1s / 3s),
        so it must measure the server, not the client or the renderer.

        Chromium fills in ``request.timing`` (responseEnd/responseStart), which
        is exactly the TTFB we want. Moli reports the timing object but leaves
        every field at 0 or -1, so trusting it silently fell back to the full
        navigation time - which includes DNS, TLS, subresource loading and the
        page's own DOMContentLoaded work. That made fast pages look slow:
        rust-lang.org scored 6884ms on Moli versus 61ms on Chromium, and
        MDN 6254ms versus 656ms, producing false 'Slow Response Time' issues.

        The document ``response`` event is measured by the client and is
        reliable on both engines (Moli 292ms where navigation took 932ms), so
        it is preferred over the fallback.
        """
        try:
            timing = response.request.timing if response else None
            if timing:
                for key in ('responseEnd', 'responseStart'):
                    value = timing.get(key)
                    if value and value > 0:
                        return float(value)
        except Exception:
            pass
        if response_event_ms is not None and response_event_ms > 0:
            return float(response_event_ms)
        return navigation_ms

    async def render_page(self, url):
        """
        Render a page with JavaScript and return the HTML content

        Returns:
            tuple: (html_content, status_code, error_message, final_url, timing)
            final_url is where the page ended up after any redirects.
            timing carries response_ms (the server's own response, excluding the
            configured render wait) and render_ms (the whole render). Keeping
            them apart matters because js_wait_time is a deliberate sleep, and
            counting it as response time flags every page as slow. It also
            carries ``content_type`` from the document response, and
            ``redirects`` - the hops taken to reach the final URL.
        """
        page = None
        empty_timing = {'response_ms': 0.0, 'render_ms': 0.0}
        try:
            page = await self.get_page()
            if not page:
                return None, 0, "No JavaScript page available", None, empty_timing

            # Navigate to the page
            try:
                started = time.monotonic()
                # Measure when the main document's response arrives. This is the
                # TTFB the 'Slow Response Time' issue should use, and it works
                # on Moli where request.timing is left empty (see _response_ms).
                # The same listener records the document's content-type and every
                # redirect hop, so the crawl result can report them instead of
                # assuming every rendered page is text/html.
                doc_response = {}
                redirects = []

                def _on_response(resp):
                    try:
                        if resp.request.resource_type != 'document':
                            return
                        if 'ms' not in doc_response:
                            doc_response['ms'] = (time.monotonic() - started) * 1000
                        headers = resp.headers or {}
                        doc_response['content_type'] = (
                            headers.get('content-type') or ''
                        ).split(';')[0].strip().lower()
                        # A redirect response is the document request receiving a
                        # 3xx before the final hop.
                        if 300 <= resp.status < 400:
                            redirects.append({
                                'url': resp.url,
                                'status_code': resp.status,
                            })
                    except Exception:
                        pass

                page.on('response', _on_response)
                try:
                    response = await page.goto(
                        url,
                        wait_until='domcontentloaded',
                        timeout=self.config.get('js_timeout', 30) * 1000
                    )
                finally:
                    try:
                        page.remove_listener('response', _on_response)
                    except Exception:
                        pass
                navigation_ms = (time.monotonic() - started) * 1000
                response_ms = self._response_ms(response, navigation_ms, doc_response.get('ms'))

                # Wait for JavaScript to render
                await asyncio.sleep(self.config.get('js_wait_time', 3))

                # Get the rendered HTML content
                html_content = await page.content()
                status_code = response.status if response else 200
                render_ms = (time.monotonic() - started) * 1000

                return html_content, status_code, None, page.url, {
                    'response_ms': response_ms, 'render_ms': render_ms,
                    'content_type': doc_response.get('content_type') or '',
                    'redirects': redirects}

            except PlaywrightTimeoutError:
                return None, 0, "JavaScript rendering timeout", None, empty_timing
            except Exception as e:
                return None, 0, f"Navigation error: {str(e)}", None, empty_timing

        except Exception as e:
            return None, 0, f"JavaScript rendering error: {str(e)}", None, empty_timing

        finally:
            if page:
                await self.return_page(page)

    def should_use_javascript(self, url):
        """Determine if a URL should use JavaScript rendering"""
        parsed = urlparse(url)
        path = parsed.path.lower()

        # Skip if it's clearly a non-HTML resource
        if path.endswith(('.pdf', '.jpg', '.jpeg', '.png', '.gif', '.css', '.js', '.xml', '.txt', '.zip')):
            return False

        return True
