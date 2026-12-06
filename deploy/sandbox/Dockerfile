FROM python:3.14-slim
ARG TARGETARCH
ARG PWSH_VERSION=7.5.0
RUN apt-get update \
    && apt-get install -y --no-install-recommends bash ca-certificates coreutils curl findutils gawk grep gzip libicu76 procps sed tar \
    && case "${TARGETARCH:-amd64}" in amd64) arch=x64 ;; arm64) arch=arm64 ;; *) exit 1 ;; esac \
    && mkdir -p /opt/microsoft/powershell/7 \
    && curl -fsSL "https://github.com/PowerShell/PowerShell/releases/download/v${PWSH_VERSION}/powershell-${PWSH_VERSION}-linux-${arch}.tar.gz" -o /tmp/pwsh.tar.gz \
    && tar -xzf /tmp/pwsh.tar.gz -C /opt/microsoft/powershell/7 \
    && rm /tmp/pwsh.tar.gz \
    && chmod +x /opt/microsoft/powershell/7/pwsh \
    && ln -s /opt/microsoft/powershell/7/pwsh /usr/local/bin/pwsh \
    && pwsh -NoLogo -NoProfile -Command '$PSVersionTable.PSVersion.ToString()' \
    && apt-get purge -y --auto-remove curl \
    && rm -rf /var/lib/apt/lists/*
RUN groupadd --gid 1000 sandbox \
    && useradd --uid 1000 --gid 1000 --home-dir /tmp --shell /bin/bash --no-create-home sandbox \
    && mkdir -p /opt/sandbox /workspace \
    && chmod 0555 /opt/sandbox
COPY --chown=root:root --chmod=0555 fs_helper.py shell_helper.py /opt/sandbox/
WORKDIR /workspace
USER sandbox
