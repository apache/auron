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

FROM centos:7

# Use the final CentOS 7 snapshot and an independent archive mirror for yum failover.
RUN set -e; \
    use_centos_archive() { \
        mirrorlist_pattern="$1"; \
        repo_path="$2"; \
        shift 2; \
        sed -E -i "s@^mirrorlist=.*${mirrorlist_pattern}.*@baseurl=https://vault.centos.org/7.9.2009/${repo_path}\\n        https://archive.kernel.org/centos-vault/7.9.2009/${repo_path}\\nfailovermethod=priority@" "$@"; \
    }; \
    echo 'sslverify=false' >> /etc/yum.conf; \
    use_centos_archive 'repo=(os|updates|extras|centosplus)' '\1/$basearch/' /etc/yum.repos.d/CentOS-Base.repo; \
    yum update -y; \
    yum install -y centos-release-scl epel-release; \
    use_centos_archive 'repo=sclo-(rh|sclo)' 'sclo/$basearch/\1/' /etc/yum.repos.d/CentOS-SCLo-*.repo; \
    sed -E -i \
        -e 's/^metalink=/#metalink=/' \
        -e 's|^#baseurl=https?://[^/]*/pub/epel/|baseurl=https://archives.fedoraproject.org/pub/archive/epel/|' \
        /etc/yum.repos.d/epel.repo; \
    yum clean all; \
    yum makecache

# install common tools
RUN yum install -y libzip unzip openssl-devel git

# install gcc-11
RUN yum install -y devtoolset-11-gcc devtoolset-11-gcc-c++
RUN echo '. /opt/rh/devtoolset-11/enable' >> ~/.bashrc

# install rust stable toolchain
RUN curl https://sh.rustup.rs > /rustup-init
RUN chmod +x /rustup-init
RUN /rustup-init -y --default-toolchain stable-x86_64-unknown-linux-gnu \
    --component rust-src,cargo,rustfmt,clippy

# install java
RUN yum install -y java-1.8.0-openjdk java-1.8.0-openjdk-devel
RUN echo 'export JAVA_HOME="/usr/lib/jvm/java-1.8.0-openjdk"' >> ~/.bashrc
