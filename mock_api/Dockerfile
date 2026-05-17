FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY shared/requirements.txt /tmp/shared-requirements.txt
COPY mock_api/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/shared-requirements.txt -r /tmp/requirements.txt

COPY shared/ /app/shared/
COPY mock_api/ /app/mock_api/

EXPOSE 8000

CMD ["uvicorn", "mock_api.main:app", "--host", "0.0.0.0", "--port", "8000"]
