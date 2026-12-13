FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt


COPY historique.py .
COPY chargement.py .
COPY batch.py .
COPY init.sql .
COPY validation.py .
COPY api_client.py .


COPY producer.py .
COPY consummer.py .
COPY app.py .

ENV PYTHONUNBUFFERED=1

CMD ["python", "batch.py"]
