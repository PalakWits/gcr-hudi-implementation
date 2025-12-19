FROM golang:1.23-alpine

WORKDIR /app

# Copy go mod files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy source code
COPY . ./

# Build the application
RUN go build -o adapter cmd/main.go

# Expose port
EXPOSE 8080

CMD ["./adapter"]