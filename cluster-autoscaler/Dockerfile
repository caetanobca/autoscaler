# Copyright 2016 The Kubernetes Authors. All rights reserved
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
FROM --platform=$BUILDPLATFORM golang:1.24 AS builder

WORKDIR /workspace

COPY . .

ARG TARGETARCH
ARG LDFLAGS_FLAG
ARG TAGS_FLAG

RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -o cluster-autoscaler-$TARGETARCH $LDFLAGS_FLAG $TAGS_FLAG
FROM gcr.io/distroless/static:nonroot
ARG TARGETARCH
COPY --from=builder /workspace/cluster-autoscaler-$TARGETARCH /cluster-autoscaler

# KWOK simulator settings
ENV KWOK_PROVISION_DELAY=90s
ENV KWOK_PROVISION_JITTER=30s

# Reliability Scheduler Plugin - Linear Regression Coefficients
ENV RELIABILITY_SCHEDULER_INTERCEPT=0.0
ENV RELIABILITY_SCHEDULER_MIN_AVAILABILITY_WEIGHT=1.0
ENV RELIABILITY_SCHEDULER_HOUR_PER_FAILURE_WEIGHT=0.0
ENV RELIABILITY_SCHEDULER_TOTAL_NODES_WEIGHT=0.0

# Reliability Scheduler Plugin - Prometheus Integration
ENV PROMETHEUS_URL=http://prometheus-k8s.monitoring.svc:9090
ENV DEFAULT_HOUR_PER_FAILURE=1.1
ENV METRICS_CACHE_TTL=5m
ENV METRICS_QUERY_TIMEOUT=100ms

WORKDIR /
CMD ["/cluster-autoscaler"]
