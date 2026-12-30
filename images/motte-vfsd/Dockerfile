# syntax=docker/dockerfile:1.29.0@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

FROM --platform=$BUILDPLATFORM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
ARG TARGETARCH
WORKDIR /src

COPY go.mod go.sum ./
COPY third_party third_party
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH GOFLAGS=-trimpath go build \
    -ldflags "-s -w" \
    -o /out/motte-vfsd ./cmd/motte-vfsd

# git serves "motte-vfsd import". The csi command mounts with mount(2), so the image needs no fusermount.
# The standalone mount command uses fusermount and is for a host that has it.
FROM debian:trixie-slim@sha256:89c1ea91e897f0fe0a3731595330bc45b8bdef4047464a07116f891a94054b31
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /out/motte-vfsd /usr/local/bin/motte-vfsd

ENTRYPOINT ["/usr/local/bin/motte-vfsd"]
