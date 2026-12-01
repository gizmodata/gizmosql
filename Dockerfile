FROM python:3.12.11

ARG TARGETPLATFORM
ARG TARGETARCH
ARG TARGETVARIANT
RUN printf "I'm building for TARGETPLATFORM=${TARGETPLATFORM}" \
    && printf ", TARGETARCH=${TARGETARCH}" \
    && printf ", TARGETVARIANT=${TARGETVARIANT} \n" \
    && printf "With uname -s : " && uname -s \
    && printf "and  uname -m : " && uname -m

# apt retries each failed fetch 5 times with backoff (the setting is removed again at the end of this RUN).
RUN echo 'Acquire::Retries "5";' > /etc/apt/apt.conf.d/80-retries && \
    apt-get update && \
    apt-get dist-upgrade --yes && \
    apt-get install -y \
    build-essential \
    automake \
    cmake \
    wget \
    gcc \
    git \
    ninja-build \
    libboost-all-dev \
    libssl-dev \
    libcurl4-openssl-dev \
    zlib1g-dev \
    numactl \
    sqlite3 \
    vim && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* /etc/apt/apt.conf.d/80-retries

# Setup the AWS Client (so we can copy S3 files to the container if needed)
RUN case ${TARGETPLATFORM} in \
         "linux/amd64")  AWSCLI_FILE=https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip  ;; \
         "linux/arm64")  AWSCLI_FILE=https://awscli.amazonaws.com/awscli-exe-linux-aarch64.zip  ;; \
    esac && \
    curl --fail --location --show-error --no-progress-meter --retry 5 --retry-all-errors --retry-max-time 120 --proto =https --proto-redir =https "${AWSCLI_FILE}" -o "awscliv2.zip" && \
    unzip awscliv2.zip && \
    aws/install && \
    rm -f awscliv2.zip

# Setup Azure Client (so we can copy Azure files to the container if needed)
RUN curl --fail --location --show-error --no-progress-meter --retry 5 --retry-all-errors --retry-max-time 120 --proto =https --proto-redir =https https://aka.ms/InstallAzureCLIDeb -o /tmp/install-azure-cli.sh && \
    bash /tmp/install-azure-cli.sh && \
    rm /tmp/install-azure-cli.sh

# Install AZCopy
RUN case ${TARGETPLATFORM} in \
         "linux/amd64")  AZCOPY_FILE=https://aka.ms/downloadazcopy-v10-linux  ;; \
         "linux/arm64")  AZCOPY_FILE=https://aka.ms/downloadazcopy-v10-linux-arm64  ;; \
    esac && \
    curl --fail --location --show-error --no-progress-meter --retry 5 --retry-all-errors --retry-max-time 120 --proto =https --proto-redir =https "${AZCOPY_FILE}" -o "azcopy.tar.gz" && \
    tar -xvf azcopy.tar.gz && \
    mv azcopy_linux_*/azcopy /usr/bin/azcopy && \
    rm -rf azcopy_linux_* azcopy.tar.gz

# Create an application user
RUN useradd app_user --create-home

ARG APP_DIR=/opt/gizmosql

RUN mkdir --parents ${APP_DIR} && \
    chown app_user:app_user ${APP_DIR} && \
    chown --recursive app_user:app_user /usr/local

# Switch to a less privileged user...
USER app_user

WORKDIR ${APP_DIR}

ENV VIRTUAL_ENV=${APP_DIR}/.venv

RUN python3 -m venv ${VIRTUAL_ENV} && \
    echo ". ${VIRTUAL_ENV}/bin/activate" >> ~/.bashrc && \
    . ~/.bashrc && \
    pip install --upgrade pip setuptools wheel

# Set the PATH so that the Python Virtual environment is referenced for subsequent RUN steps (hat tip: https://pythonspeed.com/articles/activate-virtualenv-dockerfile/)
ENV PATH="${VIRTUAL_ENV}/bin:${PATH}"

# Copy the scripts directory into the image (we copy directory-by-directory in order to maximize Docker caching)
COPY --chown=app_user:app_user scripts scripts

# Get the SQLite3 database file
RUN mkdir data && \
    curl --fail --location --show-error --no-progress-meter --retry 5 --retry-all-errors --retry-max-time 120 --proto =https --proto-redir =https https://github.com/lovasoa/TPCH-sqlite/releases/download/v1.0/TPC-H-small.db -o data/TPC-H-small.db

# Install Python requirements
COPY --chown=app_user:app_user ./requirements.txt ./
RUN pip install --requirement ./requirements.txt

# Create DuckDB database file
RUN python "scripts/create_duckdb_database_file.py" \
           --file-name="TPC-H-small.duckdb" \
           --file-path="data" \
           --overwrite-file=true \
           --scale-factor=0.01

COPY --chown=app_user:app_user CMakeLists.txt .
COPY --chown=app_user:app_user third_party third_party
COPY --chown=app_user:app_user src src

# Run the CMake build (then cleanup)
# Note: WITH_OPENTELEMETRY requires libcurl (installed above as libcurl4-openssl-dev)
RUN cmake -S . -B build -G Ninja \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX=/usr/local \
    -DWITH_OPENTELEMETRY=ON && \
    cmake --build build --target install && \
    rm -rf build src third_party CMakeLists.txt

COPY --chown=app_user:app_user ./tls ./tls

# Install DuckDB CLI for troubleshooting, etc.
ARG DUCKDB_VERSION="1.5.6"

RUN case ${TARGETPLATFORM} in \
         "linux/amd64")  DUCKDB_FILE=https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}/duckdb_cli-linux-amd64.zip  ;; \
         "linux/arm64")  DUCKDB_FILE=https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}/duckdb_cli-linux-arm64.zip  ;; \
    esac && \
    curl --fail --location --show-error --no-progress-meter --retry 5 --retry-all-errors --retry-max-time 120 --proto =https --proto-redir =https --output /tmp/duckdb.zip "${DUCKDB_FILE}" && \
    unzip /tmp/duckdb.zip -d /usr/local/bin && \
    rm /tmp/duckdb.zip

EXPOSE 31337
EXPOSE 31339

# Run a test to ensure that the server works...
#RUN scripts/test_gizmosql.sh

ENTRYPOINT ["scripts/start_gizmosql.sh"]
