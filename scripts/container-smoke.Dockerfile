ARG BASE_IMAGE=nekodb:ci-smoke
FROM ${BASE_IMAGE}

HEALTHCHECK --interval=2s --timeout=3s --start-period=2s --retries=20 \
  CMD ["/nekodb-healthcheck"]
