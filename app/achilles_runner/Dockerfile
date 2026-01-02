FROM rocker/r-ver:4.3.2

# Install system dependencies first (including wget for r2u setup, xz-utils for package extraction, g++ for compilation)
RUN apt-get update && apt-get install -y \
    libcurl4-openssl-dev \
    libssl-dev \
    libxml2-dev \
    libpq-dev \
    default-jdk \
    git \
    curl \
    wget \
    xz-utils \
    g++ \
    cmake \
    make \
    libpcre2-dev \
    liblzma-dev \
    libbz2-dev \
    zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*

# Setup r2u for pre-compiled R binaries (includes duckdb!)
# r2u provides pre-compiled binaries for all CRAN packages on Ubuntu - much faster!
RUN wget -q -O- https://eddelbuettel.github.io/r2u/assets/dirk_eddelbuettel_key.asc | tee -a /etc/apt/trusted.gpg.d/cranapt_key.asc && \
    echo "deb [arch=amd64] https://r2u.stat.illinois.edu/ubuntu jammy main" > /etc/apt/sources.list.d/cranapt.list && \
    apt-get update && \
    rm -rf /var/lib/apt/lists/*

# Configure R to use r2u repository first (for binaries), then Posit PM as fallback
RUN echo "options(repos = c(CRAN = 'https://r2u.stat.illinois.edu/ubuntu', POSIT = 'https://packagemanager.posit.co/cran/__linux__/jammy/latest'))" >> /usr/local/lib/R/etc/Rprofile.site

# Configure Java for R
RUN R CMD javareconf

# Try to install duckdb via apt from r2u (true pre-compiled binary)
RUN apt-get update && \
    (apt-get install -y r-cran-duckdb || echo "r-cran-duckdb not available via apt, will compile from source") && \
    rm -rf /var/lib/apt/lists/*

# Install CRAN dependencies (binary = much faster)
RUN R -e "install.packages(c('remotes', 'rJava', 'DBI'))"

# If duckdb wasn't available via apt, install from source (this will take 2-5 min)
RUN R -e "lib <- '/usr/local/lib/R/site-library'; \
    if (!requireNamespace('duckdb', quietly=TRUE)) { \
        cat('Compiling duckdb from source (this will take a few minutes)...\n'); \
        install.packages('duckdb', lib=lib); \
    } else { \
        cat('duckdb already installed via apt\n'); \
    }; \
    if (!require('duckdb', lib.loc=lib, quietly=TRUE)) stop('duckdb failed to install')"

# Install OHDSI packages from GitHub with explicit library path and error checking
RUN R -e "lib <- '/usr/local/lib/R/site-library'; \
    remotes::install_github('OHDSI/SqlRender', upgrade='never', lib=lib, force=TRUE); \
    if (!require('SqlRender', lib.loc=lib, quietly=TRUE)) stop('SqlRender failed to install')"

RUN R -e "lib <- '/usr/local/lib/R/site-library'; \
    remotes::install_github('OHDSI/DatabaseConnector', upgrade='never', lib=lib, force=TRUE); \
    if (!require('DatabaseConnector', lib.loc=lib, quietly=TRUE)) stop('DatabaseConnector failed to install')"

# Install Achilles (duckdb already installed above)
RUN R -e "lib <- '/usr/local/lib/R/site-library'; \
    remotes::install_github('OHDSI/Achilles', upgrade='never', dependencies=TRUE, lib=lib, force=TRUE); \
    if (!require('Achilles', lib.loc=lib, quietly=TRUE)) stop('Achilles failed to install'); \
    cat('✓ All OHDSI packages installed successfully\n')"

# Create working directory
WORKDIR /achilles

# Copy the ACHILLES runner script
COPY run_achilles.R /achilles/run_achilles.R

# Set entrypoint
ENTRYPOINT ["Rscript", "/achilles/run_achilles.R"]

