# =============================================================
# StackUp Engineering Academy — Data Engineering Assessment
# Pillar 4: Infrastructure & Governance — Task 4.1: Containerisation
# Multi-Stage Dockerfile for High Performance Presight ETL
# Candidate: Akhilesh
# File: 4.1_Dockerfile
# =============================================================

# ── Stage 1: Build & Dependency Resolution ─────────────────────
FROM python:3.11-slim AS builder

WORKDIR /build

# Install pinned runtime dependencies from requirements.txt into an isolated prefix.
# --prefer-binary uses prebuilt wheels, so no compiler toolchain is needed in the build stage.
COPY solutions/submissions/akhilesh/04_infrastructure/requirements.txt /build/requirements.txt
RUN pip install --no-cache-dir --prefix=/install \
    --default-timeout=1000 \
    --retries 10 \
    --prefer-binary \
    -r /build/requirements.txt

# ── Stage 2: Minimal Production Runtime ────────────────────────
FROM python:3.11-slim AS runtime

WORKDIR /app

# Copy installed Python packages from builder stage
COPY --from=builder /install /usr/local
ENV PYTHONUNBUFFERED=1

# Configure environment variables with sane defaults
ENV DATA_DIR=/app/datasets
ENV OUTPUT_DIR=/app/outputs

# Copy source code and default datasets
COPY datasets /app/datasets
COPY starter_files /app/starter_files
COPY solutions /app/solutions

# Compatibility symlink in case case-sensitive Linux tooling references Akhilesh vs akhilesh
RUN if [ -d "/app/solutions/submissions/akhilesh" ] && [ ! -e "/app/solutions/submissions/Akhilesh" ]; then \
        ln -s /app/solutions/submissions/akhilesh /app/solutions/submissions/Akhilesh; \
    fi

# Run as an unprivileged user; it owns only the output volume mount
RUN useradd --create-home --uid 1000 appuser && \
    mkdir -p /app/outputs && chown -R appuser:appuser /app/outputs
USER appuser

# Healthcheck to verify container viability
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD python -c "import pandas, numpy; print('Health OK')" || exit 1

# Default entrypoint executes the Full Transactions ETL Pipeline
ENTRYPOINT ["python", "solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py"]
