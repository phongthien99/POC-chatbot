FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY . .
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o /worker-sync-chat ./cmd/worker-sync-chat

FROM alpine:3.19
RUN apk add --no-cache ca-certificates
COPY --from=builder /worker-sync-chat /worker-sync-chat
CMD ["/worker-sync-chat"]
