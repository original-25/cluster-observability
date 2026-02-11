FROM python:3.11-slim

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy agent code
COPY agent.py .

# Make agent executable
RUN chmod +x agent.py

# Run as non-root user (but need root for cgroup access in K8s)
# USER 1000

CMD ["python", "-u", "agent.py"]