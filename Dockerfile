FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /hookd ./cmd/hookd

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /hookd /hookd
COPY --from=build /src/migrations /migrations
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/hookd"]
