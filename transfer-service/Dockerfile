FROM python:3.11-slim

WORKDIR /app

# Shared library first (better layer caching across services)
COPY shared /app/shared

COPY transfer-service/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY transfer-service/app /app/app

ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
