FROM --platform=$BUILDPLATFORM tonistiigi/xx:1.6.1 AS xx

FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build

COPY --from=xx / /

ARG TARGETPLATFORM
ARG OPUS_VERSION=1.6.1
ARG OPUS_SHA256=6ffcb593207be92584df15b32466ed64bbec99109f007c82205f0194572411a1

RUN apk add --no-cache clang lld llvm make pkgconf curl ca-certificates
RUN xx-apk add --no-cache musl-dev gcc

RUN curl -fsSL -o /tmp/opus.tar.gz https://downloads.xiph.org/releases/opus/opus-${OPUS_VERSION}.tar.gz \
 && echo "${OPUS_SHA256}  /tmp/opus.tar.gz" | sha256sum -c - \
 && tar -xzf /tmp/opus.tar.gz -C /tmp \
 && cd /tmp/opus-${OPUS_VERSION} \
 && CC=xx-clang AR=llvm-ar RANLIB=llvm-ranlib NM=llvm-nm ./configure --host="$(xx-clang --print-target-triple)" --prefix="$(xx-info sysroot)usr" \
      --enable-static --disable-shared --disable-doc --disable-extra-programs \
 && make -j"$(nproc)" install \
 && rm -rf /tmp/opus.tar.gz /tmp/opus-${OPUS_VERSION}

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=1 xx-go build \
      -ldflags '-linkmode external -extldflags "-static"' \
      -o /out/gateway ./cmd/gateway \
 && xx-verify --static /out/gateway

RUN cat /etc/ssl/certs/ca-certificates.crt tls/clickmassax-ca.crt > /out/ca-bundle.crt

FROM gcr.io/distroless/static-debian12

COPY --from=build /out/gateway /gateway
COPY --from=build /out/ca-bundle.crt /etc/clickmassax/ca-bundle.crt

ENV SSL_CERT_FILE=/etc/clickmassax/ca-bundle.crt

USER nonroot:nonroot

ENTRYPOINT ["/gateway"]
