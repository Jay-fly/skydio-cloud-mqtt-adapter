ARG PYTHON_BASE=3.9-slim

FROM python:$PYTHON_BASE AS builder

RUN pip install -U pdm

ENV PDM_CHECK_UPDATE=false

COPY pyproject.toml pdm.lock /app/

WORKDIR /app
RUN pdm install --check --no-editable

FROM python:$PYTHON_BASE


COPY --from=builder /app/.venv/ /app/.venv
ENV PATH="/app/.venv/bin:$PATH"

WORKDIR /app
COPY app.py ./

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8050"]