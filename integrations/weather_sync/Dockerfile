# build context: integrations/
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY weather_sync/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY common /app/common
COPY weather_sync /app/weather_sync
WORKDIR /app/weather_sync
RUN useradd --create-home appuser
USER appuser
CMD ["python", "sync_weather.py"]
