package com.objectstore.worker.api;

import com.objectstore.common.dto.HealthResponse;
import com.objectstore.worker.config.WorkerProperties;
import com.objectstore.worker.reporting.ControllerLink;
import com.objectstore.worker.reporting.WorkerIdentity;
import com.objectstore.worker.storage.FailStop;
import com.objectstore.worker.storage.VersionFile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * The worker's probes. Neither touches the disk or the network.
 *
 * <ul>
 *   <li>{@code /health} (liveness): 200 unless the mounted volume belongs to another worker. It does
 *       not depend on the controller, so a controller outage never makes an orchestrator restart
 *       the workers.</li>
 *   <li>{@code /ready} (readiness): 200 once this process is registered with the controller and has
 *       completed its first resync, and has not fail-stopped. Kubernetes uses it to pace a rolling
 *       update (the next worker is replaced only when this one has rejoined); which workers are used
 *       for data is still decided by the controller's protocol, never by this probe.</li>
 * </ul>
 */
@RestController
public class HealthController {

    private final WorkerProperties properties;
    private final VersionFile version;
    private final WorkerIdentity identity;
    private final ControllerLink link;
    private final FailStop failStop;

    public HealthController(WorkerProperties properties, VersionFile version, WorkerIdentity identity,
                            ControllerLink link, FailStop failStop) {
        this.properties = properties;
        this.version = version;
        this.identity = identity;
        this.link = link;
        this.failStop = failStop;
    }

    /** 200 normally; 503 {@code misconfigured} when the mounted volume belongs to another worker. */
    @GetMapping("/health")
    public ResponseEntity<HealthResponse> health() {
        if (version.isMisconfigured()) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new HealthResponse("misconfigured", "worker", properties.id()));
        }
        return ResponseEntity.ok(HealthResponse.worker(properties.id()));
    }

    /** 200 when registered, resynced once and not fail-stopped; otherwise 503 with the reason. */
    @GetMapping("/ready")
    public ResponseEntity<HealthResponse> ready() {
        String reason = version.isMisconfigured() ? "misconfigured"
                : failStop.failed() ? "fail_stopped"
                : !identity.isRegistered() ? "not_registered"
                : link.reportsCompleted() == 0 ? "resyncing"
                : null;
        if (reason != null) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new HealthResponse(reason, "worker", properties.id()));
        }
        return ResponseEntity.ok(HealthResponse.worker(properties.id()));
    }
}
