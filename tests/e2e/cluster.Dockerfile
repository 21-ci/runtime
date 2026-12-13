# Cluster E2E image: the host-built release binaries on the host's own distro (glibc match).
# Context: a staging dir holding rt and 21ci (cluster.sh prepares it).
ARG BASE_IMAGE=ubuntu:24.04
FROM ${BASE_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /data /etc/rt && useradd --system --uid 10001 rt && chown -R rt /data /etc/rt
COPY rt 21ci /usr/local/bin/
USER rt
ENV RT_DATA=/etc/rt
EXPOSE 8080 8081 9090 7946
ENTRYPOINT ["/usr/local/bin/rt"]
CMD ["serve"]
