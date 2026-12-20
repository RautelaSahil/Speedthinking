FROM ghcr.io/astral-sh/uv:0.13.17 AS uv
FROM python:3.12-slim
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /opt/st
COPY core/pyproject.toml core/
COPY core/speedthinking core/speedthinking
COPY uv.lock pyproject.toml ./
RUN uv sync --frozen --no-dev --no-install-project --no-editable --no-cache
ENV PATH="/opt/st/.venv/bin:${PATH}"
USER 10001:10001
CMD ["python", "-I", "-B", "-m", "speedthinking.worker", "/job"]
