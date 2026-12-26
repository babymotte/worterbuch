# Copyright (C) 2024 Michael Bachmann
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

# Where the worterbuch binary comes from:
#   source   (default) compile it inside the image build
#   prebuilt copy it from <DIST>/<TARGETPLATFORM>/ in the build context, e.g.
#            dist/linux/amd64/worterbuch (used by the release workflow, which
#            builds all binaries once and reuses them here; DIST defaults to
#            dist)
ARG BINARIES=source

FROM rust:1-trixie AS worterbuch-chef
RUN cargo install cargo-chef
RUN rustup component add rustfmt
RUN rustup component add clippy
WORKDIR /app

FROM worterbuch-chef AS worterbuch-planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM worterbuch-chef AS worterbuch-builder
COPY --from=worterbuch-planner /app/recipe.json recipe.json
RUN cargo chef cook -p worterbuch --release --recipe-path recipe.json
COPY . .
RUN cargo build -p worterbuch --release

# license texts that have to be shipped with the binaries (the prebuilt ones come
# with their own, see .github/workflows/build.yml)
FROM rust:1-trixie AS worterbuch-licenses
WORKDIR /app
COPY . .
RUN mkdir /licenses \
    && python3 .github/scripts/collect-licenses.py /licenses/THIRD-PARTY-LICENSES.txt "$(rustc -vV | sed -n 's/^host: //p')" \
    && cp LICENSE /licenses/ \
    && cp "$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html" /licenses/RUST-STD-LICENSES.html

FROM scratch AS binaries-source
COPY --from=worterbuch-builder /app/target/release/worterbuch /
COPY --from=worterbuch-licenses /licenses/ /licenses/

FROM scratch AS binaries-prebuilt
ARG TARGETPLATFORM
# directory in the build context holding the binaries, e.g. dist-commercial
# for the wb-pro image
ARG DIST=dist
COPY ${DIST}/${TARGETPLATFORM}/worterbuch /
COPY ${DIST}/${TARGETPLATFORM}/LICENSE ${DIST}/${TARGETPLATFORM}/THIRD-PARTY-LICENSES.txt ${DIST}/${TARGETPLATFORM}/RUST-STD-LICENSES.html /licenses/

FROM binaries-${BINARIES} AS binaries

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends linux-perf \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=binaries --chmod=755 /worterbuch /usr/local/bin/
COPY --from=binaries /licenses/ /usr/share/doc/worterbuch/
COPY --chmod=755 worterbuch/docker/wb-perf-top.sh /usr/local/bin/wb-perf-top
ENV WORTERBUCH_LOG=info
ENV WORTERBUCH_TRACING=info,worterbuch=debug
ENV WORTERBUCH_WS_BIND_ADDRESS=0.0.0.0
ENV WORTERBUCH_TCP_BIND_ADDRESS=0.0.0.0
ENV WORTERBUCH_USE_PERSISTENCE=true
ENV WORTERBUCH_DATA_DIR=/data
ENV WORTERBUCH_PERSISTENCE_MODE=SQLite
ENV WORTERBUCH_WS_SERVER_PORT=80
ENV WORTERBUCH_TCP_SERVER_PORT=9090
ENV WORTERBUCH_SINGLE_THREADED=false
ENV WORTERBUCH_WEBAPP=false
ENV WORTERBUCH_CHANNEL_BUFFER_SIZE=100000
ENV MALLOC_CONF=thp:always,metadata_thp:always,prof:true,prof_active:true,lg_prof_sample:19,lg_prof_interval:-1,prof_gdump:false,prof_leak:true,prof_final:false,prof_prefix:/profiling/jeprof
VOLUME [ "/data" ]
VOLUME [ "/profiling" ]
ENTRYPOINT ["/usr/local/bin/worterbuch"]
