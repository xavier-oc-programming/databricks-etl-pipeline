# No Java required — the API serves pre-computed JSON results.
# PySpark runs on Databricks, not in this container.
# This is the serving layer only — lightweight, fast startup.
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
RUN mkdir -p outputs plots
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
