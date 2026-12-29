#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# ---------------------------------------------------------------------
# Apache Auron build environment on Rocky Linux 8
# ---------------------------------------------------------------------
FROM rockylinux:8

LABEL maintainer="Apache Auron Team"
LABEL description="Rocky Linux 8 build environment for Auron project"

# ---------------------------------------------------------------------
# Basic environment setup
# ---------------------------------------------------------------------
ENV LANG=en_US.UTF-8
ENV LC_ALL=en_US.UTF-8
ENV TZ=UTC
ENV DEBIAN_FRONTEND=noninteractive

# ---------------------------------------------------------------------
# Update system and install base packages (no EPEL)
# ---------------------------------------------------------------------
RUN dnf -y update && \
    # Install build tools explicitly to avoid unrelated RPM packaging dependencies.
    dnf -y install \
        gcc gcc-c++ make \
        git curl wget unzip zip \
        tar gzip which \
        openssl openssl-devel \
        zlib-devel pkgconfig \
        ca-certificates dnf-plugins-core && \
    # Disable EPEL repos if any exist (avoid metadata errors)
    if ls /etc/yum.repos.d/epel*.repo >/dev/null 2>&1; then \
        sed -i 's/^enabled=1/enabled=0/' /etc/yum.repos.d/epel*.repo; \
    fi && \
    dnf clean all && \
    rm -rf /var/cache/dnf

# ---------------------------------------------------------------------
# Verify GCC / G++
# ---------------------------------------------------------------------
RUN gcc --version && g++ --version

# ---------------------------------------------------------------------
# Install Rust stable toolchain
# ---------------------------------------------------------------------
RUN curl https://sh.rustup.rs -sSf -o rustup-init && \
    chmod +x rustup-init && \
    ./rustup-init -y --default-toolchain stable-x86_64-unknown-linux-gnu \
    --component rust-src,cargo,rustfmt,clippy && \
    rm rustup-init
ENV PATH="/root/.cargo/bin:${PATH}"

# ---------------------------------------------------------------------
# Install Java (OpenJDK 8, 17, and 21)
# ---------------------------------------------------------------------
RUN dnf -y install java-1.8.0-openjdk java-1.8.0-openjdk-devel \
                   java-17-openjdk java-17-openjdk-devel \
                   java-21-openjdk java-21-openjdk-devel && \
    dnf clean all && \
    rm -rf /var/cache/dnf

# Create stable symlinks for JDK paths
RUN ln -sfn /usr/lib/jvm/java-1.8.0-openjdk /usr/lib/jvm/java-8 && \
    ln -sfn /usr/lib/jvm/java-17-openjdk /usr/lib/jvm/java-17 && \
    ln -sfn /usr/lib/jvm/java-21-openjdk /usr/lib/jvm/java-21

ENV JAVA_HOME="/usr/lib/jvm/java-8"
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Entrypoint script to switch JDK at runtime based on AURON_JAVA_VERSION env var
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]

# ---------------------------------------------------------------------
# Set working directory
# ---------------------------------------------------------------------
WORKDIR /auron

# ---------------------------------------------------------------------
# Default command
# ---------------------------------------------------------------------
CMD ["/bin/bash"]
