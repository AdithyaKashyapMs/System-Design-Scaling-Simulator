FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY loadgen/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY loadgen/loadgen ./loadgen
RUN useradd --create-home app
USER app
EXPOSE 8000
HEALTHCHECK --interval=5s --timeout=3s --retries=10 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/healthz')"
CMD ["uvicorn", "loadgen.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
