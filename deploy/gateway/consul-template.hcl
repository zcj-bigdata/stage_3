# consul-template renders the routing pool of the search API from Consul and supervises
# Nginx. Only instances whose readiness check passes are rendered ("service" returns the
# passing instances by default). Blocking queries make a change visible within ~1 s of
# the check result; no extra wait is configured.
consul {
  address = "consul:8500"
  retry {
    enabled  = true
    attempts = 0
    backoff  = "250ms"
  }
}

log_level = "info"

# Upstream of Nginx: one "server" line per ready search replica
template {
  source      = "/etc/consul-template/upstream.ctmpl"
  destination = "/etc/nginx/upstream/search.conf"
}

# Effective routing membership, served on :8081/routing and appended to the history
# (one JSON line per change, with the time it was rendered)
template {
  source      = "/etc/consul-template/routing.ctmpl"
  destination = "/usr/share/nginx/ops/routing.json"
  command     = "sh -c 'cat /usr/share/nginx/ops/routing.json >> /var/log/gateway/routing-history.jsonl'"
}

# Nginx runs as the child of consul-template and is reloaded (SIGHUP, graceful: requests in
# progress finish on the old workers) every time a template changes
exec {
  command       = ["nginx", "-g", "daemon off;"]
  reload_signal = "SIGHUP"
  kill_signal   = "SIGQUIT"
  splay         = "0s"
}
