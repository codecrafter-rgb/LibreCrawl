"""Run one crawl in a separate process, so its heap dies with it.

Why this exists
---------------
glibc never compacts its heap. After a crawl, freed pages are scattered between
live objects, so ``malloc_trim`` can only return the tail of each arena. The
process therefore keeps a resident set far larger than its live data: measured
in production at 275MB resident with 0MB of crawl rows actually held.

No allocator setting fixes that, because the fragmentation is inside the heap,
not at its edges. The only reliable way to give the memory back is to end the
process that owns it.

Design
------
The parent keeps a *proxy* that looks like a ``WebCrawler`` to the Flask
endpoints but holds no crawl data. The real crawler lives in a child process:

    parent (Flask)                     child (crawler process)
    ---------------                    -----------------------
    CrawlProcessProxy  --pipe-->       WebCrawler
      .start_crawl()                     start_crawl()
      .stop_crawl()                      stop_crawl()
      .get_status()    <--state--        get_status()
      .get_status_light()

Only status and stats cross the boundary on every poll; the bulky rows stay in
SQLite, which is already the source of truth for a finished crawl. When the
child exits, every byte it allocated is returned to the OS at once.

The child is a supervisor: it runs the crawl in a worker thread and reports
progress while the thread works, because ``WebCrawler.start_crawl`` returns
immediately and crawls in its own thread.
"""
from __future__ import annotations

import multiprocessing as mp
import os
import pickle
import queue
import threading
import time
import traceback


def _child_main(conn, url, user_id, session_id, config, max_idle_seconds,
                url_list=None, headless=False):
    """Child process entry point: own a WebCrawler and serve status requests.

    Runs the crawl, then answers ``status`` / ``light`` / ``stop`` / ``pause``
    / ``resume`` messages until the parent asks it to exit or it goes idle.
    """
    # Imported here so the parent does not pay for these imports in its own
    # process, and so a child that fails to import reports the error cleanly.
    from src.crawler import WebCrawler

    crawler = None
    exit_reason = 'unknown'
    try:
        crawler = WebCrawler()
        crawler.config.update(config or {})
        ok, message = crawler.start_crawl(url, user_id=user_id, session_id=session_id,
                                          url_list=url_list, headless=headless)
        # start_crawl creates the database row before crawling, so crawl_id is
        # available here even though the crawl itself is still running.
        conn.send(('started', ok, message, getattr(crawler, 'crawl_id', None)))

        if not ok:
            exit_reason = f'start failed: {message}'
            return

        last_command = time.monotonic()
        while True:
            # Drain commands without blocking, so status stays responsive.
            try:
                msg = conn.poll(0.25) and conn.recv()
            except (EOFError, OSError):
                exit_reason = 'parent closed the pipe'
                break
            except Exception:
                msg = None

            if msg:
                kind = msg[0]
                last_command = time.monotonic()
                if kind == 'status':
                    conn.send(('status', crawler.get_status()))
                elif kind == 'light':
                    conn.send(('light', crawler.get_status_light()))
                elif kind == 'stop':
                    crawler.stop_crawl()
                    conn.send(('stopped', True))
                    exit_reason = 'stopped by request'
                    break
                elif kind == 'pause':
                    conn.send(('paused', crawler.pause_crawl()))
                elif kind == 'resume':
                    conn.send(('resumed', crawler.resume_crawl()))
                elif kind == 'exit':
                    conn.send(('bye', True))
                    exit_reason = 'exit requested'
                    break

            if not crawler.is_running:
                # Crawl finished on its own. Keep serving status for a while so
                # the UI can read results, then exit and release everything.
                exit_reason = 'crawl finished'
                # Record the final status before leaving the loop: the parent
                # keeps this as its last-known snapshot, which is what it serves
                # once this process is gone. Deliberately light - the rows stay
                # in SQLite and the parent must not hold them.
                final_status = None
                try:
                    final_status = crawler.get_status_light()
                except Exception:
                    final_status = None
                idle_deadline = time.monotonic() + max_idle_seconds
                while time.monotonic() < idle_deadline:
                    try:
                        msg = conn.poll(0.5) and conn.recv()
                    except (EOFError, OSError):
                        msg = None
                        break
                    if not msg:
                        continue
                    kind = msg[0]
                    if kind in ('status', 'light'):
                        fn = crawler.get_status if kind == 'status' else crawler.get_status_light
                        conn.send((kind, fn()))
                    elif kind == 'pause':
                        conn.send(('paused', (False, 'Crawl already finished')))
                    elif kind == 'resume':
                        conn.send(('resumed', crawler.resume_crawl()))
                    elif kind == 'stop':
                        conn.send(('stopped', True))
                        break
                    elif kind == 'exit':
                        break
                if final_status is not None:
                    try:
                        conn.send(('final', final_status))
                    except Exception:
                        pass
                break

    except Exception as e:
        try:
            conn.send(('error', f'{e}\n{traceback.format_exc()}'))
        except Exception:
            pass
        exit_reason = f'child error: {e}'
    finally:
        try:
            if crawler is not None:
                crawler.stop_crawl()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass
        # Nothing else to do: returning ends the process and its heap.
        print(f"[crawl-worker] exiting ({exit_reason})", flush=True)


class ProxyEventLog:
    """Stand-in for ``CrawlEventLog`` on the parent side.

    The real journal lives in the crawl process. Rather than replaying it, this
    asks the proxy for a full snapshot and returns it as one round of events:
    the poller resets, then applies url/link/issue events exactly as it would
    against an in-process crawler. That keeps the existing UI working without
    teaching it a second data path.
    """

    epoch = 'subprocess'

    def __init__(self, owner=None):
        self._owner = owner
        # Bumped whenever the snapshot changes shape (new crawl, loaded crawl),
        # so a polling client resets instead of merging stale rows.
        self.epoch = 'subprocess-0'

    def new_epoch(self):
        n = int(self.epoch.rsplit('-', 1)[-1]) + 1 if '-' in self.epoch else 1
        self.epoch = f'subprocess-{n}'

    def events_since(self, seq, epoch):
        """Return the whole crawl as events the first time, none afterwards."""
        owner = self._owner
        if owner is None:
            return False, [], 0, self.epoch

        reset = epoch != self.epoch
        if not reset and seq:
            # Client already has everything; nothing new to send. The snapshot
            # only changes at completion, and that bumps the epoch.
            return False, [], 0, self.epoch

        urls, links, issues = owner._snapshot_rows()
        events = []
        events.extend({'kind': 'url', 'data': u} for u in urls)
        events.extend({'kind': 'link', 'data': l} for l in links)
        events.extend({'kind': 'issue', 'data': i} for i in issues)
        return True, events, len(events), self.epoch

    def emit(self, kind, data):
        pass

    def emit_many(self, kind, items):
        pass


class _DbLinkManager:
    """Minimal stand-in for ``LinkManager`` backed by saved links.

    The endpoints that touch ``crawler.link_manager`` only read ``all_links``
    (exports, n-grams, link status backfill), so loading them from SQLite per
    call is enough and keeps the parent from holding them.
    """

    def __init__(self, crawl_id):
        self.crawl_id = crawl_id

    @property
    def all_links(self):
        if not self.crawl_id:
            return []
        try:
            from src.crawl_db import load_crawl_links
            return load_crawl_links(self.crawl_id)
        except Exception as e:
            print(f"[crawl-worker] could not load links for {self.crawl_id}: {e}")
            return []

    def get_stats(self):
        links = self.all_links
        return {'discovered': len(links), 'pending': 0}


class CrawlProcessProxy:
    """Parent-side handle that behaves like a WebCrawler without holding data.

    The Flask endpoints only need start/stop/pause/resume and a status dict, so
    they can talk to this instead of an in-process crawler. Every large object
    stays in the child (or in SQLite), which is what keeps the parent flat.
    """

    def __init__(self, timeout_start=30, timeout_call=60):
        self.process = None
        self.conn = None
        self.crawl_id = None
        self.is_running = False
        self.base_url = None
        self.event_log = ProxyEventLog(self)
        self._timeout_start = timeout_start
        self._timeout_call = timeout_call
        self._lock = threading.Lock()
        self._last_status = {}

    # -- lifecycle ---------------------------------------------------------

    def start_crawl(self, url, user_id=None, session_id=None, config=None,
                    max_idle_seconds=120, url_list=None, headless=False):
        self._spawn(url, user_id, session_id, config or {}, max_idle_seconds,
                    url_list=url_list, headless=headless)
        kind, ok, message, crawl_id = self._recv(self._timeout_start)
        if kind == 'error':
            self._reap()
            return False, message
        self.crawl_id = crawl_id
        self.base_url = url
        self.is_running = bool(ok)
        return ok, message

    def _spawn(self, url, user_id, session_id, config, max_idle_seconds,
               url_list=None, headless=False):
        # 'spawn' avoids inheriting the parent's threads and open sockets,
        # which fork would duplicate into the child.
        ctx = mp.get_context('spawn')
        parent_conn, child_conn = ctx.Pipe()
        proc = ctx.Process(
            target=_child_main,
            args=(child_conn, url, user_id, session_id, config, max_idle_seconds,
                  url_list, headless),
            daemon=True,
            name='crawl-worker',
        )
        proc.start()
        child_conn.close()  # only the child keeps its end
        self.process = proc
        self.conn = parent_conn

    def _recv(self, timeout):
        if not self.conn:
            return ('error', False, 'no crawl process', None)
        if not self.conn.poll(timeout):
            return ('error', False, f'crawl process did not answer within {timeout}s', None)
        try:
            return self.conn.recv()
        except (EOFError, OSError):
            return ('error', False, 'crawl process exited', None)

    def _request(self, kind, timeout=None):
        with self._lock:
            if not self.conn or not self.process or not self.process.is_alive():
                return None
            try:
                self.conn.send((kind,))
            except (BrokenPipeError, OSError):
                return None
            reply = self._recv(timeout or self._timeout_call)
        return reply

    def _reap(self):
        """Close the pipe and join the child so it cannot linger."""
        try:
            if self.conn:
                self.conn.close()
        except Exception:
            pass
        self.conn = None
        proc, self.process = self.process, None
        if proc is not None:
            try:
                proc.join(timeout=5)
                if proc.is_alive():
                    proc.terminate()
                    proc.join(timeout=5)
            except Exception:
                pass
        self.is_running = False

    def stop_crawl(self):
        reply = self._request('stop')
        self._reap()
        return True, "Crawl and PageSpeed analysis stopped"

    def get_crawl_id(self):
        """Database id of the crawl this proxy started, if known."""
        return self.crawl_id

    def pause_crawl(self):
        reply = self._request('pause')
        if reply and reply[0] == 'paused':
            return reply[1]
        return False, "Crawl process is not responding"

    def resume_crawl(self):
        reply = self._request('resume')
        if reply and reply[0] == 'resumed':
            return reply[1]
        return False, "Crawl process is not responding"

    # -- read-only views ---------------------------------------------------

    def _alive(self):
        return bool(self.process and self.process.is_alive() and self.conn)

    # -- row access -------------------------------------------------------
    #
    # The HTTP API reads crawler.crawl_results and crawler.link_manager
    # directly (exports, n-grams, visualisation, link status backfill). The
    # proxy has no live state, so these load from SQLite on demand. That keeps
    # the endpoints working without the parent retaining crawl data, which is
    # the whole point of running the crawl in a child process.
    #
    # Loaded per call rather than cached: caching would put the rows straight
    # back into the parent's memory.

    @property
    def crawl_results(self):
        return self._load_urls()

    @property
    def link_manager(self):
        return _DbLinkManager(self.crawl_id)

    def _load_urls(self):
        if not self.crawl_id:
            return []
        try:
            from src.crawl_db import load_crawled_urls
            return load_crawled_urls(self.crawl_id)
        except Exception as e:
            print(f"[crawl-worker] could not load urls for {self.crawl_id}: {e}")
            return []

    def _snapshot_rows(self):
        """(urls, links, issues) for the current crawl, from SQLite."""
        if not self.crawl_id:
            return [], [], []
        try:
            from src.crawl_db import (
                load_crawl_issues, load_crawl_links, load_crawled_urls,
            )
            return (load_crawled_urls(self.crawl_id),
                    load_crawl_links(self.crawl_id),
                    load_crawl_issues(self.crawl_id))
        except Exception as e:
            print(f"[crawl-worker] could not load rows for {self.crawl_id}: {e}")
            return [], [], []

    def get_status_light(self):
        if not self._alive():
            if self._last_status:
                return self._last_status
            return {'status': 'idle', 'stats': {'crawled': 0, 'discovered': 0},
                    'progress': 0, 'memory': {}, 'memory_data': {},
                    'results_released': True}
        reply = self._request('light')
        if reply and reply[0] == 'light':
            was_running = self.is_running
            self._cache_light(reply[1])
            # Rows only become final when the crawl stops. Bump the epoch so a
            # polling client resets and pulls the completed snapshot instead of
            # keeping the empty one it accumulated while the crawl ran.
            if was_running and not self.is_running:
                self.event_log.new_epoch()
            return reply[1]
        if reply and reply[0] == 'final':
            was_running = self.is_running
            self._cache_light(reply[1])
            if was_running:
                self.event_log.new_epoch()
            return reply[1]
        return self._last_status or {'status': 'idle', 'stats': {}, 'progress': 0}

    def get_status(self):
        if not self._alive():
            # The crawl process is gone. Its rows are in SQLite, so serve the
            # snapshot from there: callers poll after a crawl finishes (that is
            # how results are collected), and returning an empty snapshot would
            # look like a crawl that found nothing.
            return self._status_from_db()

        # While the crawl is running, callers only need status/stats: sending
        # every row on each poll serialises tens of thousands of dicts, which
        # is expensive for both sides and pointless mid-crawl (the rows are
        # incomplete anyway). BoostSEO treats `urls` as optional and falls back
        # to stats.crawled, so the light view is enough while running.
        light = self.get_status_light()
        if light.get('status') == 'running':
            return light

        reply = self._request('status')
        if reply and reply[0] == 'status':
            # Cache only the light view. Keeping the full snapshot would hold
            # every url/link/issue dict in the parent, which is exactly the
            # retention the subprocess exists to prevent (observed: 87k links
            # kept the server at 115MB with the child long gone).
            self._cache_light(reply[1])
            return reply[1]
        return self._status_from_db()

    def _cache_light(self, status):
        """Remember status/stats only, never the row arrays."""
        if not isinstance(status, dict):
            return
        light = {k: v for k, v in status.items()
                 if k not in ('urls', 'links', 'issues')}
        self._last_status = light
        self.is_running = status.get('status') == 'running'

    def _status_from_db(self):
        """Rebuild a status snapshot from the persisted crawl, when available."""
        if not self.crawl_id:
            light = self.get_status_light()
            light.setdefault('urls', [])
            light.setdefault('links', [])
            light.setdefault('issues', [])
            return light
        try:
            from src.crawl_db import (
                load_crawl_links, load_crawl_issues, load_crawled_urls,
            )

            urls = load_crawled_urls(self.crawl_id)
            links = load_crawl_links(self.crawl_id)
            issues = load_crawl_issues(self.crawl_id)
        except Exception as e:
            print(f"[crawl-worker] could not load crawl {self.crawl_id}: {e}")
            light = dict(self._last_status or {})
            light.setdefault('urls', [])
            light.setdefault('links', [])
            light.setdefault('issues', [])
            return light

        # Keep the last known stats (crawled/discovered counts) so the client
        # sees a consistent picture; only the rows come from the database.
        snapshot = dict(self._last_status or {})
        snapshot.setdefault('status', 'completed')
        snapshot['urls'] = urls
        snapshot['links'] = links
        snapshot['issues'] = issues
        stats = dict(snapshot.get('stats') or {})
        stats.setdefault('crawled', len(urls))
        snapshot['stats'] = stats
        return snapshot

    def wait_until_done(self, timeout=600, interval=1.0):
        """Block until the crawl stops running, or the timeout expires."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            light = self.get_status_light()
            if light.get('status') not in ('running',):
                return True
            time.sleep(interval)
        return False

    def shutdown(self):
        self._request('exit', timeout=3)
        self._reap()
