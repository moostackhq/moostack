FROM scratch
ARG TARGETARCH
COPY --chmod=0755 console-${TARGETARCH} /usr/local/bin/console
COPY --chmod=0644 LICENSE /LICENSE
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/console"]
