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

# The image has no python/ folder: every package is at the top, where the commands in k3s/*.yaml look for it.
COPY python/tour tour
COPY python/blocks blocks
COPY services services
COPY python/business business
COPY python/n8n n8n
COPY python/connect connect
COPY python/tickets tickets

USER 10001
