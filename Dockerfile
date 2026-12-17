FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -buildvcs=false -trimpath -o /app ./cmd/server
FROM alpine:3.22
RUN apk add --no-cache ca-certificates && adduser -D app
USER app
COPY --from=build /app /app
ENV LISTEN_ADDR=0.0.0.0:8080
EXPOSE 8080
ENTRYPOINT ["/app"]
