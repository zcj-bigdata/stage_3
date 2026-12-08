# Nginx supervised by consul-template: the template renders the upstream of the search
# API from Consul and sends SIGHUP to Nginx (graceful reload) whenever it changes.
FROM nginx:1.27.3-alpine
ARG CONSUL_TEMPLATE_VERSION=0.39.1
RUN apk add --no-cache curl unzip \
 && curl -fsSL "https://releases.hashicorp.com/consul-template/${CONSUL_TEMPLATE_VERSION}/consul-template_${CONSUL_TEMPLATE_VERSION}_linux_amd64.zip" -o /tmp/ct.zip \
 && unzip /tmp/ct.zip -d /usr/local/bin \
 && rm /tmp/ct.zip \
 && mkdir -p /etc/nginx/upstream /usr/share/nginx/ops /var/log/gateway
COPY nginx.conf /etc/nginx/nginx.conf
COPY consul-template.hcl upstream.ctmpl routing.ctmpl /etc/consul-template/
ENTRYPOINT ["consul-template", "-config=/etc/consul-template/consul-template.hcl"]
