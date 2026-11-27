# seedkv server and CLI. Build: docker build -t seedkv .
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/ ./cmd/seedkv ./cmd/seedkvctl \
 && mkdir -p /out/data

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/seedkv /out/seedkvctl /usr/local/bin/
COPY --from=build --chown=65532:65532 /out/data /data
USER nonroot
VOLUME /data
EXPOSE 7001 7101 7201
ENTRYPOINT ["seedkv"]
