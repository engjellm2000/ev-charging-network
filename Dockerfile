# syntax=docker/dockerfile:1

# ---- build ----------------------------------------------------------------
FROM golang:1.27-alpine AS build
WORKDIR /src
# Dependencies first, so code changes don't re-download them.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Static binary: no C library needed at runtime. The map, migrations and
# dashboard are embedded, so this one file is the whole app.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/evcharge ./cmd/evcharge

# ---- run ------------------------------------------------------------------
# Distroless: no shell or package manager, runs as an unprivileged user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/evcharge /evcharge
USER nonroot:nonroot
# serve listens on $ADDR, and the healthcheck reads the same variable, so
# changing the port here keeps them in step.
ENV ADDR=0.0.0.0:8080
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=4s --start-period=20s --retries=3 \
    CMD ["/evcharge", "healthcheck"]
ENTRYPOINT ["/evcharge"]
# MockPay is off unless -mock-payments is passed: set up a real provider
# (PAYMENT_WEBHOOK_SECRET, PAYMENT_CHECKOUT_URL) for anything public.
CMD ["serve"]
