FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY main.go panel.html ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/infinall-proxy .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=build /out/infinall-proxy /app/infinall-proxy
ENV PORT=8890 \
    DATA_DIR=/data
VOLUME /data
EXPOSE 8890
CMD ["/app/infinall-proxy"]
