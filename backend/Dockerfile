# Stage 1: Build binary inside container
FROM golang:1.20-alpine AS builder

WORKDIR /app

# Enable git and SSL certificates for Go proxy fetching
RUN apk add --no-cache git ca-certificates

COPY go.mod ./
RUN go mod download

COPY . .

# Compile optimized static binary
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o main .

# Stage 2: Deploy minimal runtime
FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/main .
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

EXPOSE 8085

CMD ["./main"]
