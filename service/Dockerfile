FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .
COPY static ./static
# Cloud Run sets $PORT; one worker keeps the in-memory cache simple
CMD exec gunicorn --bind :$PORT --workers 1 --threads 4 --timeout 60 app:app
