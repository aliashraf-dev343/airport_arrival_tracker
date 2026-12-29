FROM python:3.13-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY arrivals arrivals
COPY producer producer
COPY consumer consumer
COPY dashboard dashboard
RUN useradd --create-home app
USER app
