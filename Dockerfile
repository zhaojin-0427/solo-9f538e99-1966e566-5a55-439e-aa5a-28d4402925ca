# Solo Archive — zero-dependency Python 3.11 standard-library service.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    MALLOC_ARENA_MAX=2 \
    TZ=UTC \
    DATA_DIR=/data \
    HOST=0.0.0.0 \
    PORT=8080 \
    ALT_PORT=8000 \
    ARCHIVE_MAX_DECOMPRESSED_MB=16

WORKDIR /app

# Application code only (samples/results/.git are excluded by .dockerignore).
COPY soloarchive /app/soloarchive
COPY scripts /app/scripts

RUN groupadd -r solo && useradd -r -g solo -d /data -s /usr/sbin/nologin solo \
    && mkdir -p /data \
    && chown -R solo:solo /data /app

VOLUME ["/data"]
EXPOSE 8080 8000

HEALTHCHECK --interval=5s --timeout=5s --start-period=5s --retries=12 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/api/health', timeout=3).status == 200 else 1)"

USER solo

# Binds PORT (8080) and ALT_PORT (8000) in the same process; both serve the
# identical API.  Data lives on the /data volume.
CMD ["python", "-m", "soloarchive.server"]
