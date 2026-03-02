FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN python -m pip install --no-cache-dir --upgrade pip \
    && if [ -s /app/requirements.txt ]; then python -m pip install --no-cache-dir -r /app/requirements.txt; fi

COPY collector.py /app/collector.py

RUN addgroup --system app && adduser --system --ingroup app app \
    && mkdir -p /data/state /data/output \
    && chown -R app:app /app /data

USER app

VOLUME ["/data"]

ENV SQLITE_PATH=/data/state/collector_state.db \
    OUTPUT_FILE_PATH=/data/output/collector.jsonl \
    DRY_RUN=true \
    OUTPUT_STDOUT=true \
    ENABLE_API_POLL=true \
    POLL_INTERVAL_SEC=30

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD python -c "import os,pathlib,sys; p=pathlib.Path(os.getenv('SQLITE_PATH','/data/state/collector_state.db')).parent; p.mkdir(parents=True,exist_ok=True); f=p/'.healthcheck'; f.write_text('ok'); f.unlink(); sys.exit(0)"

ENTRYPOINT ["python", "/app/collector.py"]
