FROM rocker/r-ver:4.3.2

WORKDIR /app

# Install system dependencies including Java for rJava
RUN apt-get update && apt-get install -y \
    libpq-dev \
    libcurl4-openssl-dev \
    libssl-dev \
    libxml2-dev \
    git \
    default-jdk \
    r-cran-rjava \
    && rm -rf /var/lib/apt/lists/* \
    && R CMD javareconf

# Install R packages
RUN R -e "install.packages(c('remotes', 'DatabaseConnector', 'SqlRender', 'jsonlite'), repos='https://cloud.r-project.org/')"

# Install Achilles from OHDSI
RUN R -e "remotes::install_github('OHDSI/Achilles@v1.7.2')"

# Copy Achilles execution script
COPY run_achilles.R .

# Make script executable
RUN chmod +x run_achilles.R

CMD ["Rscript", "run_achilles.R"]



