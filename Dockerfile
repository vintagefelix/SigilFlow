# Author: Felix Wu
# Copyright 2026 Felix Wu
# SPDX-License-Identifier: Apache-2.0

FROM golang:1.23-alpine AS builder
# Use the mirror that is reachable from the build network; the default
# proxy.golang.org times out in CN environments.
ENV GOPROXY=https://goproxy.cn,direct
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN mkdir -p /out && \
    CGO_ENABLED=0 go build -o /out/ ./cmd/... ./demo/cmd/...

FROM alpine:3.19
RUN apk add --no-cache tzdata
COPY --from=builder /out/controlplane /controlplane
COPY --from=builder /out/configserver /configserver
COPY --from=builder /out/flow-agent /flow-agent
COPY --from=builder /out/flow-bpf /flow-bpf
COPY --from=builder /out/flow-engine /flow-engine
COPY --from=builder /out/listen /listen
COPY --from=builder /out/algorithm /algorithm
COPY --from=builder /out/review /review
COPY --from=builder /out/fusion /fusion
COPY --from=builder /out/dispatch /dispatch
COPY --from=builder /out/branch /branch
COPY --from=builder /out/demorouter /demorouter
COPY --from=builder /out/joinagent /joinagent
COPY --from=builder /out/loadgen /loadgen
COPY --from=builder /src/LICENSE /src/NOTICE /licenses/
EXPOSE 8080 10000 18000 18080 18081 18082 18086 18090
ENTRYPOINT ["/controlplane"]
