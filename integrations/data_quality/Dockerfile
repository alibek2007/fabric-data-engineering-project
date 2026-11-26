# build context: integrations/
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 GX_ANALYTICS_ENABLED=False \
    DQ_REPORT_DIR=/data/reports DQ_CACHE_DIR=/data/cache DQ_BOT_STATE=/data/bot_state.json
WORKDIR /app
COPY data_quality/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY common /app/common
COPY weather_sync /app/weather_sync
COPY data_quality /app/data_quality
RUN useradd --create-home appuser && mkdir -p /data && chown appuser /data
USER appuser
WORKDIR /app/data_quality
CMD ["python", "bot.py"]
