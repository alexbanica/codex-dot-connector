FROM python:3.13-slim-bookworm@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7
ARG TARGETARCH
RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# SHA-256 digests from GitHub release asset metadata for rust-v0.180.0.
RUN set -eux; \
    case "$TARGETARCH" in \
      arm64) arch=aarch64; digest=bb96fb69894e0047233cb116a231cb14048c48245dd3a78cc4133925e5c580d8 ;; \
      amd64) arch=x86_64; digest=2cb8bcc392ab7d5a18e767bbd7350fbd88d499ada25d6ba7baaf33dc10b70cb2 ;; \
      *) exit 1 ;; \
    esac; \
    asset="codex-package-${arch}-unknown-linux-musl.tar.gz"; \
    python -c 'import sys, urllib.request; urllib.request.urlretrieve(sys.argv[1], "/tmp/codex.tar.gz")' \
      "https://github.com/openai/codex/releases/download/rust-v0.180.0/$asset"; \
    printf '%s  /tmp/codex.tar.gz\n' "$digest" | sha256sum -c -; \
    mkdir /opt/codex; \
    tar -xzf /tmp/codex.tar.gz --no-same-owner -C /opt/codex; \
    rm /tmp/codex.tar.gz

ENV PATH="/opt/codex/bin:${PATH}" PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN codex --version | grep -Fx 'codex-cli 0.180.0' \
    && groupadd -g 12000 connector \
    && useradd -M -u 12001 -g 12000 -d /tmp controller \
    && useradd -M -u 12002 -g 12000 -d /tmp worker \
    && useradd -M -u 12003 -g 12000 -d /tmp fetchbroker \
    && useradd -M -u 12004 -g 12000 -d /tmp projectworker \
    && useradd -M -u 12005 -g 12000 -d /tmp projectinference \
    && install -d -m 2770 -o 12002 -g 12000 /run/codex-dot \
    && install -d -m 2750 -o 12005 -g 12000 /run/codex-dot-inference \
    && install -d -m 0700 -o 12001 -g 12000 /var/lib/connector \
    && install -d -m 0700 -o 12003 -g 12000 /var/lib/connector-v3-broker \
    && install -d -m 2750 -o 12003 -g 12000 /var/lib/connector-v3-broker/snapshots \
    && install -d -m 0700 -o 12004 -g 12000 /var/lib/connector-v3-workflow \
    && install -d -m 0700 -o 12004 -g 12000 /var/lib/connector-v3-evidence \
    && install -d -m 0700 -o 12002 -g 12000 /var/lib/codex /var/lib/probe \
    && install -d -m 0500 -o 12005 -g 12000 /var/lib/connector-v3-inference/cwd \
    && install -d -m 0700 -o 12005 -g 12000 /var/lib/codex-v3
WORKDIR /app
COPY connector/ /app/connector/
USER 12002:12000
