FROM python:3.11-slim

# ---- system hardening / smaller image ----
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Application source. node.py / adversary.py / client.py / crypto_utils.py / transport.py
COPY src/ ./src/
WORKDIR /app/src

# The concrete process (node / adversary / client / keygen) is chosen by the
# `command:` in docker-compose.yml, so the same image serves every role.
CMD ["python", "node.py"]
