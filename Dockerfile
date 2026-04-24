FROM python:3.11-slim

WORKDIR /app

RUN adduser --disabled-password --gecos '' appuser && chown -R appuser:appuser /app
USER appuser

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/

# Persiapan environment dan folder data untuk SQLite
ENV DB_PATH=/app/data/dedup.db
RUN mkdir -p /app/data

EXPOSE 8080
CMD ["python", "-m", "src.main"]
