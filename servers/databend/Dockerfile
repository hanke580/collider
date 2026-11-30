# The Databend server of the paper's run: datafuselabs/databend (v1.2.881), with an entrypoint that exits when
# databend-query exits (see entrypoint.sh).
#
#   docker build -t collider-databend servers/databend
#   docker run -d --name collider-databend --restart always --memory 48g -p 127.0.0.1:3307:3307 collider-databend
FROM datafuselabs/databend@sha256:847b20b0cfbadaa8dd87fc5c023db1d07042e9be6231dfc8303e75feefd94bf8
COPY entrypoint.sh /collider-entrypoint.sh
RUN chmod +x /collider-entrypoint.sh
ENTRYPOINT ["/collider-entrypoint.sh"]
