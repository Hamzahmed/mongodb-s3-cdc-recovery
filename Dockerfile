FROM python:3.12-slim

WORKDIR /workspace
COPY pyproject.toml README.md ./
COPY src ./src
COPY config ./config
COPY scripts ./scripts
RUN pip install --no-cache-dir .

CMD ["mongo-s3-cdc", "stream"]
