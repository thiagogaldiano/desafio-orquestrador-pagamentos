FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -o /orquestrador ./cmd/orquestrador

FROM alpine:3.20
COPY --from=build /orquestrador /orquestrador
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/orquestrador"]
