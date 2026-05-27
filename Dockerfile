FROM golang:1.24 AS builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /app/bin/app ./cmd/main.go

FROM alpine:3.19
WORKDIR /app

RUN adduser -D appuser
COPY --from=builder /app/bin/app /app/app

EXPOSE 8080
USER appuser
CMD ["/app/app"]
