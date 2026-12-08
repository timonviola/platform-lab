# catalog-init: a tiny helper image for the bootstrap Job - glue, not a
# service. Just enough to run bootstrap.sh: POSIX sh + curl + jq.
FROM alpine:3.20

RUN apk add --no-cache curl jq

COPY bootstrap/bootstrap.sh /usr/local/bin/bootstrap.sh
RUN chmod +x /usr/local/bin/bootstrap.sh

ENTRYPOINT ["/usr/local/bin/bootstrap.sh"]
