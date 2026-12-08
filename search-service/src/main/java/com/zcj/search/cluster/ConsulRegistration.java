package com.zcj.search.cluster;

import com.zcj.common.Json;
import com.zcj.search.SearchEvidence;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Registers this search replica in Consul when it starts, so the gateway discovers it
 * without any manual configuration, and removes it on a clean stop.
 *
 * The registration carries an HTTP check on {@code GET /ready}: Consul calls it every
 * {@code CONSUL_CHECK_INTERVAL} and only instances whose check passes are rendered into the
 * Nginx upstream. A replica that crashes or becomes unready therefore leaves the routing
 * pool when its check fails; when it recovers (same {@code WORKER_ID}) it registers again or
 * its check passes again, and it returns to the pool. An instance that stays critical for
 * 10 minutes is deregistered by Consul itself.
 *
 * If Consul is not reachable when the replica starts, the registration is retried every
 * 5 seconds in the background: the replica does not depend on the start order.
 */
public class ConsulRegistration implements AutoCloseable {

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .version(HttpClient.Version.HTTP_1_1)
            .build();

    private final SearchClusterSettings settings;
    private final SearchEvidence evidence;
    private final ScheduledExecutorService retry;
    private volatile boolean registered = false;

    public ConsulRegistration(SearchClusterSettings settings, SearchEvidence evidence) {
        this.settings = settings;
        this.evidence = evidence;
        this.retry = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "consul-registration");
            t.setDaemon(true);
            return t;
        });
    }

    /** JSON body of {@code PUT /v1/agent/service/register}. */
    static Map<String, Object> registration(SearchClusterSettings s) {
        Map<String, Object> check = new LinkedHashMap<>();
        check.put("CheckID", "ready-" + s.workerId());
        check.put("Name", "search readiness (" + s.workerId() + ")");
        check.put("HTTP", s.advertisedUrl() + "/ready");
        check.put("Method", "GET");
        check.put("Interval", s.consulCheckInterval());
        check.put("Timeout", "1s");
        check.put("DeregisterCriticalServiceAfter", "10m");

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ID", s.workerId());
        body.put("Name", s.consulService());
        body.put("Address", s.advertisedHost());
        body.put("Port", s.advertisedPort());
        body.put("Tags", List.of("design-" + s.design()));
        body.put("Meta", Map.of("worker", s.workerId(), "design", s.design()));
        body.put("Check", check);
        return body;
    }

    public ConsulRegistration start() {
        if (settings.consulUrl().isBlank()) {
            return this;
        }
        retry.execute(this::register);
        return this;
    }

    private void register() {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(settings.consulUrl() + "/v1/agent/service/register"))
                    .timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString(Json.toJson(registration(settings))))
                    .build();
            HttpResponse<String> response = CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new IllegalStateException("Consul answered " + response.statusCode() + ": " + response.body());
            }
            registered = true;
            event("consul_registered", settings.consulService() + " " + settings.workerId() + " at "
                    + settings.advertisedHost() + ":" + settings.advertisedPort());
            System.out.printf("[SEARCH] registered in Consul %s as %s%n", settings.consulUrl(), settings.workerId());
        } catch (Exception e) {
            event("consul_registration_failed", e.getMessage());
            System.out.printf("[SEARCH] Consul %s not reachable (%s), retrying in 5 s%n", settings.consulUrl(), e.getMessage());
            retry.schedule(this::register, 5, TimeUnit.SECONDS);
        }
    }

    public boolean registered() {
        return registered;
    }

    /** Clean stop: the instance leaves the routing pool at once, without waiting for a failed check. */
    @Override
    public void close() {
        retry.shutdownNow();
        if (!registered) {
            return;
        }
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(settings.consulUrl()
                            + "/v1/agent/service/deregister/" + settings.workerId()))
                    .timeout(Duration.ofSeconds(3))
                    .PUT(HttpRequest.BodyPublishers.noBody())
                    .build();
            CLIENT.send(request, HttpResponse.BodyHandlers.discarding());
            event("consul_deregistered", settings.workerId());
        } catch (Exception ignored) {
            // Consul will deregister it after the check stays critical
        }
    }

    private void event(String name, String detail) {
        if (evidence != null) {
            evidence.event(name, detail);
        }
    }
}
