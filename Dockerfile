# The build stage runs on the builder's own architecture and cross-compiles,
# so a multi-platform build needs no emulation.
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
COPY cmd ./cmd
COPY app ./app
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -o /out/alertengine .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/alertengine /alertengine
ENTRYPOINT ["/alertengine"]
