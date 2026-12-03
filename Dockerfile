FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# The archive is read-only at runtime; the demo never writes to it.
RUN useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000

# One worker: all queries must share the same in-process archive reader.
CMD ["gunicorn", "--workers", "1", "--threads", "16", "--timeout", "120", \
     "--bind", "0.0.0.0:8000", "app.wsgi:app"]
