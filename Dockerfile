# Use Python 3.11 slim image as base
FROM python:3.11-slim

# Moli version bundled into the image. Bump deliberately: it is the browser
# that renders every JavaScript-crawled page, so a version change should be
# re-validated with tests/js_engine_compare.py.
ARG MOLI_VERSION=1.1.30
ARG TARGETARCH=amd64

# Set working directory
WORKDIR /app

# Install system dependencies.
#
# Two groups here:
#   * Playwright/Chromium libraries — Chromium is bundled as a manual escape
#     hatch and is never started by default (see js_renderer.py).
#   * libcurl/libfontconfig/libfreetype/libpng/libexpat/libuuid — runtime
#     shared-library dependencies of the Moli binary itself.
RUN apt-get update && apt-get install -y \
    wget \
    curl \
    gnupg \
    ca-certificates \
    fonts-liberation \
    libasound2 \
    libatk-bridge2.0-0 \
    libatk1.0-0 \
    libatspi2.0-0 \
    libcups2 \
    libdbus-1-3 \
    libdrm2 \
    libgbm1 \
    libgtk-3-0 \
    libnspr4 \
    libnss3 \
    libwayland-client0 \
    libxcomposite1 \
    libxdamage1 \
    libxfixes3 \
    libxkbcommon0 \
    libxrandr2 \
    libfontconfig1 \
    libfreetype6 \
    libpng16-16 \
    libexpat1 \
    libuuid1 \
    zlib1g \
    libstdc++6 \
    xdg-utils \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first for better layer caching
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Install Playwright system dependencies for all browsers (requires root)
RUN playwright install-deps

# ---------------------------------------------------------------------------
# Bundle Moli.
#
# Moli is a single static-ish Rust binary that serves CDP, so it replaces the
# Chromium download as the default JS engine. It is pinned by MOLI_VERSION and
# verified with --version so a bad download fails the build instead of
# producing an image that silently falls back to Chromium at runtime.
# ---------------------------------------------------------------------------
RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) moli_arch=x86_64-unknown-linux-gnu ;; \
      arm64) moli_arch=aarch64-unknown-linux-gnu ;; \
      *) echo "unsupported architecture: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    moli_url="https://github.com/lexmount/moli/releases/download/v${MOLI_VERSION}/moli-${moli_arch}.tar.gz"; \
    curl --proto '=https' --tlsv1.2 -fsSL "$moli_url" -o /tmp/moli.tar.gz; \
    mkdir -p /tmp/moli; \
    tar -xzf /tmp/moli.tar.gz -C /tmp/moli --strip-components=1; \
    install -m 0755 /tmp/moli/moli /usr/local/bin/moli; \
    rm -rf /tmp/moli /tmp/moli.tar.gz; \
    moli --version

# Create a non-root user to run the application
RUN groupadd -r librecrawl && useradd -r -g librecrawl -u 1000 librecrawl \
    && mkdir -p /home/librecrawl && chown -R librecrawl:librecrawl /home/librecrawl

# Copy application code
COPY --chown=librecrawl:librecrawl . .

# Create directory for user database if it doesn't exist
RUN mkdir -p /app/data && chown -R librecrawl:librecrawl /app/data

# Change ownership of the entire app directory
RUN chown -R librecrawl:librecrawl /app

# Switch to non-root user
USER librecrawl

# Chromium is still installed as a manual escape hatch (set
# LIBRECRAWL_JS_FALLBACK_CHROMIUM=1), but it is never launched automatically:
# Moli is the default engine and a silent engine swap would make crawl results
# and memory use unpredictable.
RUN playwright install chromium

# Expose Flask port
EXPOSE 5000

# Set environment variables
ENV FLASK_APP=main.py
ENV PYTHONUNBUFFERED=1
# Pin the listener port. Hosts inject PORT for their own routing, but this
# service's callers address a fixed port (LIBRECRAWL_URL, EXPOSE, compose), so
# LIBRECRAWL_PORT takes precedence and keeps the server on 5000 regardless.
ENV LIBRECRAWL_PORT=5000
# Moli verifies TLS with libcurl, not the browser trust store. Point it at the
# Debian bundle explicitly so a stale/empty default store cannot fail crawls.
ENV MOLI_CA_CERT=/etc/ssl/certs/ca-certificates.crt

# glibc gives every thread that allocates its own malloc arena (default limit
# 8 x CPU cores), and freed pages often stay mapped inside those arenas. A
# crawl spawns worker, auto-save and sitemap threads repeatedly, so without a
# cap the resident set ratchets up across crawls and never comes back down:
# observed 240MB resident while Python held only ~5k live objects.
#
# This does NOT limit concurrency: threads are unaffected, they just share two
# memory pools instead of each getting a private one. Crawling is I/O bound, so
# the added lock contention is negligible next to the memory saved.
ENV MALLOC_ARENA_MAX=2
# Return freed pages to the OS sooner instead of keeping them for reuse.
ENV MALLOC_TRIM_THRESHOLD_=131072
ENV MALLOC_MMAP_THRESHOLD_=131072

# Run the application
# The command is handled by docker-compose.yml
CMD ["python", "main.py"]
