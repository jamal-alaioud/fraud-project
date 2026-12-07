# Recipe for the producer container: a small Python image + our script.
FROM python:3.12-slim

WORKDIR /app

# Install the libraries first (Docker caches this step, so rebuilds are fast).
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Then copy our code.
COPY producer.py .

CMD ["python", "producer.py"]
