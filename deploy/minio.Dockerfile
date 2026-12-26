FROM golang:1.26-bookworm AS build
ENV CGO_ENABLED=0
RUN go install github.com/minio/minio@v0.0.0-20260212201848-7aac2a2c5b7c
RUN go install github.com/minio/mc@v0.0.0-20251106162529-77f82e18b540
FROM debian:bookworm-slim
COPY --from=build /go/bin/minio /go/bin/mc /usr/local/bin/
ENTRYPOINT ["minio"]
