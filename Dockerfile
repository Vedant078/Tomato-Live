# Single image used for both the FastAPI server and the async dispatch worker.
#   API (default): uvicorn app.main:app --host 0.0.0.0 --port 8000
#   Worker:        python -m app.worker_main

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Create a non-root user for running application processes
RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

# Copy package metadata and application package, then install dependencies
COPY pyproject.toml ./
COPY app ./app
RUN pip install --no-cache-dir .

USER appuser

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
