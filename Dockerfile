# Runs src/producer.py. Built and started by the `producer` service in docker-compose.yml.
FROM python:3.12.9-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN useradd --create-home --uid 10001 app

WORKDIR /app

# Install dependencies before copying the code, so editing src/ doesn't
# invalidate the (slow) pip install layer.
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY src/ ./src/

USER app

CMD ["python", "src/producer.py"]
