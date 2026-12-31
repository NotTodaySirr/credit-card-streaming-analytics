FROM python:3.12-slim
WORKDIR /app
RUN mkdir /var/lib/odap-live && chown 10001:10001 /var/lib/odap-live
COPY server.py store.py ./live/
USER 10001:10001
CMD ["python", "-B", "-m", "live.server"]
