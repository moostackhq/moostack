FROM --platform=$BUILDPLATFORM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS certs

FROM scratch
ARG TARGETARCH
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --chmod=0755 server-${TARGETARCH} /usr/local/bin/server
COPY --chmod=0644 LICENSE /LICENSE
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/server"]
