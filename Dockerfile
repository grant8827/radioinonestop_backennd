# Build stage
FROM golang:alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o server .

# Run stage
FROM alpine:latest
# ffmpeg is required at runtime — it is spawned per live stream by the Go server.
# ca-certificates: needed for outbound TLS. tzdata: correct timestamps in logs.
RUN apk --no-cache add ca-certificates tzdata ffmpeg curl tar
WORKDIR /app
COPY --from=builder /app/server .
# Listener countries: download the free DB-IP Country Lite database at build
# time (no account or key needed; licence CC BY 4.0, credited on the Listeners
# page). DB-IP publishes one file per month, so fall back to last month's file
# early in a month. A failed download does not stop the build; the server then
# logs "[geoip] No country database found" and saves listeners as Unknown.
RUN \
    this_month=$(date -u +%Y-%m); \
    last_month=$(date -u -d "@$(( $(date -u +%s) - 2764800 ))" +%Y-%m); \
    for m in "$this_month" "$last_month"; do \
      if curl -fsSL "https://download.db-ip.com/free/dbip-country-lite-${m}.mmdb.gz" -o /tmp/dbip.mmdb.gz; then \
        gunzip -c /tmp/dbip.mmdb.gz > /app/dbip-country-lite.mmdb && rm -f /tmp/dbip.mmdb.gz && \
        echo "GeoIP: DB-IP Country Lite ${m} installed" && break; \
      fi; \
    done; \
    [ -s /app/dbip-country-lite.mmdb ] || echo "WARNING: DB-IP country database download failed"
# Optional: MaxMind GeoLite2-Country instead (used first when present).
# Set MAXMIND_LICENSE_KEY as a Railway build argument / secret.
ARG MAXMIND_LICENSE_KEY
RUN if [ -n "$MAXMIND_LICENSE_KEY" ]; then \
      curl -fSL "https://download.maxmind.com/app/geoip_download?edition_id=GeoLite2-Country&license_key=${MAXMIND_LICENSE_KEY}&suffix=tar.gz" \
        -o /tmp/geo.tar.gz && \
      tar -xz -C /tmp -f /tmp/geo.tar.gz && \
      mv /tmp/GeoLite2-Country_*/GeoLite2-Country.mmdb /app/GeoLite2-Country.mmdb && \
      rm -rf /tmp/geo.tar.gz /tmp/GeoLite2-Country_*; \
    fi
EXPOSE 8080
CMD ["./server"]
