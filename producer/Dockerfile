# SahlPay producer: publishes simulated transactions to Kafka (mode kafka)
FROM python:3.11.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt producer/requirements.txt
RUN python -m pip install --no-cache-dir -r producer/requirements.txt

COPY . producer/

RUN useradd --create-home producer
USER producer

ENTRYPOINT ["python", "-m", "producer"]
CMD ["--mode", "kafka", "--rate", "20", "--bootstrap-servers", "kafka:9092", \
     "--merchants", "/app/data/merchants.json"]
