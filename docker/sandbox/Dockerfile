# Python sandbox for the analysis-report tasks (bench/shop/sandbox.py). Runs with --network none,
# a read-only root filesystem and only the run's workspace mounted at /work.
FROM python:3.12-slim
RUN pip install --no-cache-dir pandas==2.2.3 numpy==2.1.3 matplotlib==3.9.2 tabulate==0.9.0
ENV MPLCONFIGDIR=/tmp HOME=/tmp MPLBACKEND=Agg PYTHONDONTWRITEBYTECODE=1
WORKDIR /work
