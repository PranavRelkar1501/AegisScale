FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /srv

# Build context is the repo root (see docker-compose.yml).
COPY daemon/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common/ ./common/
COPY daemon/autoscaler/ ./autoscaler/
COPY daemon/predictor.py .

CMD ["python", "predictor.py"]
