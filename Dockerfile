# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/sprite-opencode-gateway .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/sprite-opencode-gateway /sprite-opencode-gateway
# Numeric so Kubernetes runAsNonRoot can verify it (distroless "nonroot").
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/sprite-opencode-gateway"]
CMD ["serve"]
