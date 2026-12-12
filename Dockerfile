FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
COPY cmd ./cmd
COPY app ./app
RUN CGO_ENABLED=0 go build -trimpath -o /out/alertengine .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/alertengine /alertengine
ENTRYPOINT ["/alertengine"]
