FROM scratch
ARG TARGETARCH
COPY --chmod=0755 server-${TARGETARCH} /usr/local/bin/server
COPY --chmod=0644 LICENSE /LICENSE
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/server"]
