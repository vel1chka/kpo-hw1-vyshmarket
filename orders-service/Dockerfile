FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /app/orders-service ./cmd

FROM alpine:3.20
RUN apk add --no-cache wget ca-certificates
COPY --from=builder /app/orders-service /orders-service
EXPOSE 8082
CMD ["/orders-service"]