# syntax=docker/dockerfile:1
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway

FROM alpine:3.22
# wget (busybox) is used by the compose and Kubernetes health checks.
RUN adduser -D -H -u 10001 gateway
USER 10001
COPY --from=build /out/gateway /usr/local/bin/gateway
EXPOSE 8003
ENTRYPOINT ["/usr/local/bin/gateway"]
