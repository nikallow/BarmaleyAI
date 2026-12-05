FROM python:3.14-slim

ARG TARGETARCH
ARG PWSH_VERSION=7.5.0

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        ca-certificates \
        coreutils \
        curl \
        findutils \
        gawk \
        grep \
        gzip \
        libicu76 \
        procps \
        sed \
        tar \
    && case "${TARGETARCH:-amd64}" in \
        amd64) PWSH_ARCH="x64" ;; \
        arm64) PWSH_ARCH="arm64" ;; \
        *) echo "Unsupported architecture: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
    && mkdir -p /opt/microsoft/powershell/7 \
    && curl -fsSL "https://github.com/PowerShell/PowerShell/releases/download/v${PWSH_VERSION}/powershell-${PWSH_VERSION}-linux-${PWSH_ARCH}.tar.gz" \
        -o /tmp/powershell.tar.gz \
    && tar -xzf /tmp/powershell.tar.gz -C /opt/microsoft/powershell/7 \
    && rm -f /tmp/powershell.tar.gz \
    && chmod +x /opt/microsoft/powershell/7/pwsh \
    && ln -s /opt/microsoft/powershell/7/pwsh /usr/local/bin/pwsh \
    && pwsh -NoLogo -NoProfile -Command '$PSVersionTable.PSVersion.ToString()' \
    && apt-get purge -y --auto-remove curl \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --gid 1000 sandbox \
    && useradd --uid 1000 --gid 1000 --home-dir /tmp --shell /bin/bash --no-create-home sandbox \
    && mkdir -p /opt/sandbox /workspace \
    && chown root:root /opt/sandbox \
    && chmod 0555 /opt/sandbox

COPY --chown=root:root --chmod=0555 fs_helper.py /opt/sandbox/fs_helper.py
COPY --chown=root:root --chmod=0555 pwsh_helper.py /opt/sandbox/pwsh_helper.py

WORKDIR /workspace
USER sandbox
