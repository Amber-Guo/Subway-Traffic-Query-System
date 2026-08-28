# Build context is the project root; the Dockerfiles run the services
# as modules so the whole (small) project is copied in.
FROM python:3.12-slim

WORKDIR /app

# Install dependencies first for better layer caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the application source
COPY . .

# Entrypoint is defined per-service in docker-compose.yml; the default here
# runs the Data Producer.
CMD ["python", "-m", "data_producer.producer"]
