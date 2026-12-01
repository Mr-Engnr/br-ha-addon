# Built by the Home Assistant Supervisor from this folder (build.yaml picks the base per architecture).
ARG BUILD_FROM=ghcr.io/home-assistant/amd64-base-python:3.12-alpine3.21
FROM $BUILD_FROM
WORKDIR /srv
COPY requirements.txt .
RUN pip3 install --no-cache-dir --break-system-packages -r requirements.txt
COPY agent ./agent
COPY run.sh /run.sh
RUN chmod a+x /run.sh
CMD ["/run.sh"]
