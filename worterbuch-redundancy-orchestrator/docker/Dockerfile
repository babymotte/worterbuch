# Copyright (C) 2026 Michael Bachmann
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

# Build from the workspace root:
#   docker build -f worterbuch-redundancy-orchestrator/docker/Dockerfile --build-arg WORTERBUCH_VERSION=<version> .

ARG WORTERBUCH_VERSION
# image (without tag) this one is based on, e.g. babymotte/wb-pro
ARG BASE_IMAGE=babymotte/worterbuch
# source (default): compile inside the image build;
# prebuilt: copy from <DIST>/<TARGETPLATFORM>/ in the build context
ARG BINARIES=source

FROM rust:1-trixie AS wbro-chef
RUN cargo install cargo-chef
RUN rustup component add rustfmt
RUN rustup component add clippy
WORKDIR /app

FROM wbro-chef AS wbro-planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM wbro-chef AS wbro-builder
COPY --from=wbro-planner /app/recipe.json recipe.json
RUN cargo chef cook -p worterbuch-redundancy-orchestrator --release --recipe-path recipe.json
COPY . .
RUN cargo build -p worterbuch-redundancy-orchestrator --release

# license texts that have to be shipped with the binaries (the prebuilt ones come
# with their own, see .github/workflows/build.yml)
FROM rust:1-trixie AS wbro-licenses
WORKDIR /app
COPY . .
RUN mkdir /licenses \
    && python3 .github/scripts/collect-licenses.py /licenses/THIRD-PARTY-LICENSES.txt "$(rustc -vV | sed -n 's/^host: //p')" \
    && cp LICENSE /licenses/ \
    && cp "$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html" /licenses/RUST-STD-LICENSES.html

FROM scratch AS binaries-source
COPY --from=wbro-builder /app/target/release/worterbuch-redundancy-orchestrator /
COPY --from=wbro-licenses /licenses/ /licenses/

FROM scratch AS binaries-prebuilt
ARG TARGETPLATFORM
ARG DIST=dist
COPY ${DIST}/${TARGETPLATFORM}/worterbuch-redundancy-orchestrator /
COPY ${DIST}/${TARGETPLATFORM}/LICENSE ${DIST}/${TARGETPLATFORM}/THIRD-PARTY-LICENSES.txt ${DIST}/${TARGETPLATFORM}/RUST-STD-LICENSES.html /licenses/

FROM binaries-${BINARIES} AS binaries

FROM ${BASE_IMAGE}:${WORTERBUCH_VERSION}
WORKDIR /app
COPY --from=binaries --chmod=755 /worterbuch-redundancy-orchestrator /usr/local/bin/
COPY --from=binaries /licenses/ /usr/share/doc/worterbuch-redundancy-orchestrator/
ENV WORTERBUCH_LOG=info,worterbuch_orchestrator_common::stats=warn
ENV WORTERBUCH_TRACING=info,worterbuch_redundancy_orchestrator=debug,worterbuch_orchestrator_common=debug,worterbuch=debug
ENV WBREDUNDANCY_NEGOTIATION_PORT=8181
ENV WBREDUNDANCY_SYNC_PORT=8282
ENV WBREDUNDANCY_STATS_PORT=8383
ENV WBREDUNDANCY_WB_EXECUTABLE=/usr/local/bin/worterbuch
VOLUME [ "/profiling" ]
ENTRYPOINT ["/usr/local/bin/worterbuch-redundancy-orchestrator"]
