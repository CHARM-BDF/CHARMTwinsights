
FROM python:3.10-slim

# Install system dependencies. 'build-essential' is crucial for many Python packages (numpy, scipy, etc.)
RUN apt-get update && apt-get install -y \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Install Poetry. 2.0.1 matches the services and reads lock-version 2.1.
RUN pip install --no-cache-dir poetry==2.0.1

# Set the working directory inside the container
WORKDIR /app

# Copy dependency management files. The lock file pins every version, so the
# image installs the same packages on every build.
COPY pyproject.toml poetry.lock ./

# Install dependencies. --no-root is correct here.
RUN poetry install --no-interaction --no-root --only main

# Create the directory for pickled models inside the container (RECOMMENDED)
RUN mkdir -p pickled_models

# Copy your pickled models folder into the image.
COPY pickled_models/ ./pickled_models/
COPY twinsight_model twinsight_model

# Copy your predict.py script AND the 'predict' executable shell script
# Ensure 'predict' (the shell script) exists locally in your coxmodel folder
COPY predict.py ./
COPY predict ./

# Copy metadata files for container-based registration
COPY README.md ./
COPY examples.json ./
COPY input_schema.yaml output_schema.yaml ./

# Make the 'predict' shell script executable
RUN chmod +x predict

# no entrypoint or cmd, that will be handled by the model server