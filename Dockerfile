# One image for the gateway AND the mock servers: same code, different start command.
FROM python:3.12-slim

# Don't write .pyc files; print logs straight away (no buffering), so `docker compose logs` is live.
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

# Install packages first: this layer is reused until requirements.txt changes,
# so rebuilding after a code change takes seconds, not minutes.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY gateway ./gateway
COPY mock_upstream ./mock_upstream
COPY scripts ./scripts

# Don't run as root inside the container.
RUN useradd --create-home --uid 10001 app
USER app

EXPOSE 8080
CMD ["uvicorn", "gateway.main:app", "--host", "0.0.0.0", "--port", "8080"]
