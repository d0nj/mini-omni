FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS builder

ARG TARGETOS
ARG TARGETARCH

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/mini-omni ./cmd/mini-omni
RUN mkdir -p /out/data

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/mini-omni /mini-omni
COPY --from=builder --chown=65532:65532 /out/data /data

VOLUME ["/data"]
EXPOSE 15000

ENV GOMEMLIMIT=100MiB

USER 65532:65532
ENTRYPOINT ["/mini-omni"]
CMD ["--listen", "0.0.0.0:15000", "--data-dir", "/data"]
