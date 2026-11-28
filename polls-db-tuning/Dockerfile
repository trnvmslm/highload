FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY sql sql
COPY tuning tuning
CMD ["python", "-m", "tuning"]
