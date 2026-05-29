FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY . .
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o /chatbot-service ./cmd/chatbot-service

FROM alpine:3.19
RUN apk add --no-cache ca-certificates
COPY --from=builder /chatbot-service /chatbot-service
CMD ["/chatbot-service"]
