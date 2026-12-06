FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api api
COPY cmd cmd
COPY internal internal
RUN CGO_ENABLED=0 go build -trimpath -o /kubecan ./cmd/kubecan

FROM scratch
LABEL org.opencontainers.image.licenses="Apache-2.0"
COPY LICENSE /licenses/kubecan/LICENSE
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /kubecan /kubecan
USER 65532:65532
ENTRYPOINT ["/kubecan"]
