FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY shared/requirements.txt /tmp/shared-requirements.txt
COPY scheduler/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/shared-requirements.txt -r /tmp/requirements.txt

COPY shared/ /app/shared/
COPY scheduler/ /app/scheduler/
COPY scripts/ /app/scripts/

EXPOSE 8002

CMD ["uvicorn", "scheduler.main:app", "--host", "0.0.0.0", "--port", "8002"]
