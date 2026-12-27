FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /repo
RUN pip install --no-cache-dir pytest==8.3.2 pika==1.3.2 "psycopg[binary]==3.2.1" redis==5.0.8 prometheus-client==0.20.0
COPY worker ./worker
COPY ingestor ./ingestor
COPY db ./db
COPY data/sample/sample_laps.csv ./data/sample/sample_laps.csv
COPY data/backup/abu_dhabi_gp_2026_reconstructed.csv ./data/backup/abu_dhabi_gp_2026_reconstructed.csv
COPY tests ./tests
CMD ["pytest", "-v", "tests"]
