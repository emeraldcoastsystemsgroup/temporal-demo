# One image for every microservice and every business worker: the pod's command says which one it is.
#
# Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
# Version: 1.0.0
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

# The libraries change rarely, so they get a layer of their own: requirements.txt pins the same versions as setup.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY tour tour
COPY blocks blocks
COPY services services
COPY business business
COPY n8n n8n
COPY connect connect
COPY tickets tickets

USER 10001
