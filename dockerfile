FROM public.ecr.aws/c7u5t5f2/golang-alpine:latest AS builder
# FROM golang:alpine AS builder

LABEL stage=gobuilder

ENV CGO_ENABLED 0

RUN apk update --no-cache && apk add --no-cache tzdata git

WORKDIR /build

COPY . .
RUN go mod tidy
COPY ./etc /app/etc
RUN go build -ldflags="-s -w" -o /app/cronjob ./cronjob.go

FROM public.ecr.aws/c7u5t5f2/alpine:latest

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /usr/share/zoneinfo/Asia/Shanghai /usr/share/zoneinfo/Asia/Shanghai
ENV TZ=Asia/Shanghai

WORKDIR /app
COPY --from=builder /app/cronjob /app/cronjob
COPY --from=builder /app/etc /app/etc

CMD ["./cronjob", "-f", "etc/cronjob.yaml"]