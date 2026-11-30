# The benchmark status collector: one Python file plus git. Writes only under /scratch, so the root filesystem can be
# read-only. Alpine 3.23 ships git >= 2.45 (GIT_NO_LAZY_FETCH).
FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
RUN apk add --no-cache python3 git ca-certificates \
    && mkdir /scratch && chown 10001:10001 /scratch
COPY collector.py /app/collector.py
ENV PYTHONDONTWRITEBYTECODE=1 TMPDIR=/scratch
USER 10001
# Loops every 60 s, uploading to $SITE_DATA_URL; --workdir defaults to /scratch. Local preview: pass
# `--out /scratch/status.json --dump-dir <dir>` as arguments.
ENTRYPOINT ["python3", "-I", "/app/collector.py"]
