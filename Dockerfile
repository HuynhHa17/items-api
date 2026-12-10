FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

RUN useradd --system --uid 10001 --no-create-home appuser

WORKDIR /srv
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY items_api ./items_api

USER 10001
ENV PYTHONUNBUFFERED=1 \
    SERVICE_ROLE=catalog \
    APP_PORT=9898 \
    METRICS_PORT=9797 \
    ADMIN_PORT=9999 \
    FAULT_ENABLED=0

EXPOSE 9898 9797

CMD ["python", "-m", "items_api.server"]
