FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY worker/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common/aicommon ./aicommon
COPY worker/worker ./worker
RUN useradd --create-home app
USER app
CMD ["python", "-m", "worker.main"]
