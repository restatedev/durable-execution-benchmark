# Static load-generator binary. Build for the Graviton nodes with:
#   docker buildx build --platform linux/arm64 -t <registry>/loadgen:<tag> loadgen/
FROM --platform=$BUILDPLATFORM golang:1.27.3 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /loadgen .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /loadgen /loadgen
ENTRYPOINT ["/loadgen"]
