FROM python:3.11-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

RUN pip install kafka-python psycopg2-binary

COPY . . 
#← copy SEMUA file di folder kafka

CMD ["python", "consumer.py"]