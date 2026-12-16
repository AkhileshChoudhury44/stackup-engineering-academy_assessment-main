# =============================================================
# StackUp Engineering Academy — Data Engineering Assessment
# Pillar 4: Infrastructure & Governance — Task 4.1: Containerisation
# Multi-Stage Dockerfile for High Performance Presight ETL
# Candidate: Akhilesh
# File: Dockerfile
# =============================================================

# ── Stage 1: Build & Dependency Resolution ─────────────────────
FROM python:3.11-slim AS builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Install pinned minimal dependencies via requirements.txt
RUN printf "pandas==2.2.2\nnumpy==1.26.4\nduckdb==0.10.2\n" > /build/requirements.txt && \
    pip install --no-cache-dir --user \
    --default-timeout=1000 \
    --retries 10 \
    --prefer-binary \
    -r /build/requirements.txt

# ── Stage 2: Minimal Production Runtime ────────────────────────
FROM python:3.11-slim AS runtime

WORKDIR /app

# Copy installed Python packages from builder stage
COPY --from=builder /root/.local /root/.local
ENV PATH=/root/.local/bin:$PATH
ENV PYTHONUNBUFFERED=1

ENV DATA_DIR=/app/datasets
ENV OUTPUT_DIR=/app/outputs

# Copy source code and datasets
COPY datasets /app/datasets
COPY starter_files /app/starter_files
COPY solutions /app/solutions

# Compatibility symlink in case case-sensitive Linux tooling references Akhilesh vs akhilesh
RUN if [ -d "/app/solutions/submissions/akhilesh" ] && [ ! -e "/app/solutions/submissions/Akhilesh" ]; then \
        ln -s /app/solutions/submissions/akhilesh /app/solutions/submissions/Akhilesh; \
    fi

RUN mkdir -p /app/outputs && chmod 777 /app/outputs

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD python -c "import pandas, numpy, duckdb; print('Health OK')" || exit 1

ENTRYPOINT ["python", "solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py"]
