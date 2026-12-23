FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY simulador ./simulador
RUN CGO_ENABLED=0 go build -o /simulador ./simulador

FROM alpine:3.20
COPY --from=build /simulador /simulador
EXPOSE 9090
ENTRYPOINT ["/simulador"]
