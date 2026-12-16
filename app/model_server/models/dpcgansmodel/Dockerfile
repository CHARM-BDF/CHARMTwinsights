FROM python:3.11-slim

RUN pip install poetry

WORKDIR /app

COPY pyproject.toml poetry.lock ./
# Drop Poetry's download cache: it duplicates the installed wheels (several GB with torch).
RUN poetry install --no-interaction --no-root \
    && rm -rf /root/.cache/pypoetry/cache /root/.cache/pypoetry/artifacts

COPY dpcgan_model.pkl predict.py predict ./
COPY input_schema.yaml output_schema.yaml ./

RUN chmod +x predict

# No ENTRYPOINT or CMD, just use the script directly
