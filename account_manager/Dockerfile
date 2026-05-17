FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY shared/requirements.txt /tmp/shared-requirements.txt
COPY account_manager/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/shared-requirements.txt -r /tmp/requirements.txt

COPY shared/ /app/shared/
COPY account_manager/ /app/account_manager/

EXPOSE 8001

CMD ["uvicorn", "account_manager.main:app", "--host", "0.0.0.0", "--port", "8001"]
