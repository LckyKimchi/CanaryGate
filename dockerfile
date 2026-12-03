FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY go.mod go.sum* ./
COPY *.go ./
RUN go mod tidy && CGO_ENABLED=0 go build -o canarygate .

FROM alpine:3.20
WORKDIR /app
COPY --from=builder /app/canarygate .
EXPOSE 8000
CMD ["./canarygate"]