package com.klu.msrl.service;

import com.klu.msrl.audit.AuditRecord;
import com.klu.msrl.audit.AuditService;
import com.klu.msrl.cluster.ClusterGateway;
import com.klu.msrl.config.MsrlProperties;
import com.klu.msrl.core.AnomalyDetector;
import com.klu.msrl.core.HealthEvaluator;
import com.klu.msrl.core.PolicyEngine;
import com.klu.msrl.model.Anomaly;
import com.klu.msrl.model.HealthState;
import com.klu.msrl.model.MetricSample;
import com.klu.msrl.model.StatusSnapshot;
import com.klu.msrl.source.MetricSourceClient;
import com.klu.msrl.source.SecondarySignal;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class MsrlOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(MsrlOrchestrator.class);

    private final MsrlProperties props;
    private final MetricSourceClient client;
    private final SecondarySignal secondary;
    private final ClusterGateway gateway;
    private final AuditService audit;
    private final MeterRegistry registry;

    private final AnomalyDetector detector;
    private final HealthEvaluator evaluator;
    private final PolicyEngine policy;
    private final String source;

    private Double lastGoodValue = null;
    private int lastKnownGood;
    private Anomaly lastAnomaly = Anomaly.NONE;

    private volatile boolean enabled;
    private volatile StatusSnapshot snapshot;

    private final AtomicInteger stateGauge = new AtomicInteger(0);
    private final AtomicInteger targetGauge = new AtomicInteger(0);
    private final AtomicInteger currentGauge = new AtomicInteger(0);
    private final AtomicLong ageGauge = new AtomicLong(0);
    private final Counter transitions;
    private final Counter actuatorErrors;

    public MsrlOrchestrator(MsrlProperties props, MetricSourceClient client, SecondarySignal secondary,
                            ClusterGateway gateway, AuditService audit, MeterRegistry registry) {
        this.props = props;
        this.client = client;
        this.secondary = secondary;
        this.gateway = gateway;
        this.audit = audit;
        this.registry = registry;
        this.detector = new AnomalyDetector(props);
        this.evaluator = new HealthEvaluator(props);
        this.policy = new PolicyEngine(props);
        this.source = props.deployment() + "/metric";
        this.enabled = props.enabled();
        this.lastKnownGood = props.safeFloor();

        Gauge.builder("msrl_source_state", stateGauge, AtomicInteger::doubleValue)
                .description("0=HEALTHY 1=DEGRADED 2=FAILED 3=RECOVERING").tag("source", source).register(registry);
        Gauge.builder("msrl_target_replicas", targetGauge, AtomicInteger::doubleValue)
                .tag("source", source).register(registry);
        Gauge.builder("msrl_current_replicas", currentGauge, AtomicInteger::doubleValue)
                .tag("source", source).register(registry);
        Gauge.builder("msrl_sample_age_seconds", ageGauge, AtomicLong::doubleValue)
                .tag("source", source).register(registry);
        this.transitions = Counter.builder("msrl_state_transitions_total").tag("source", source).register(registry);
        this.actuatorErrors = Counter.builder("msrl_actuator_errors_total").tag("source", source).register(registry);
    }

    @Scheduled(fixedDelayString = "${msrl.poll-interval-ms}")
    public synchronized void tick() {
        Instant now = Instant.now();

        MetricSample sample = client.fetch();
        Optional<Integer> secReplicas = secondary.estimateReplicas();
        Anomaly anomaly = detector.detect(sample, now, secReplicas);
        if (anomaly != Anomaly.NONE && anomaly != Anomaly.TRANSIENT) {
            registry.counter("msrl_anomalies_total", "source", source, "type", anomaly.name()).increment();
        }
        lastAnomaly = anomaly;
        if (anomaly == Anomaly.NONE && sample.ok()) {
            lastGoodValue = sample.value();
        }

        HealthState prev = evaluator.state();
        HealthState state = evaluator.update(anomaly);
        if (state != prev) {
            transitions.increment();
            log.warn("State transition {} -> {} (anomaly={})", prev, state, anomaly);
            audit.record(new AuditRecord(now, source, state.name(), anomaly.name(), valueOf(sample),
                    null, null, null, "TRANSITION " + prev + "->" + state, "OK"));
        }

        int current;
        Optional<Integer> paused;
        try {
            current = gateway.currentReplicas();
            paused = gateway.pausedAt();
        } catch (Exception e) {
            actuatorErrors.increment();
            log.error("Cannot read cluster state: {}", e.getMessage());
            audit.record(new AuditRecord(now, source, state.name(), anomaly.name(), valueOf(sample),
                    null, null, null, "READ_CLUSTER", "ERROR: " + e.getMessage()));
            publish(now, sample, state, anomaly, 0, null);
            return;
        }

        Integer target = null;
        Integer rKeda = null;
        String action = "NONE";
        String result = "OK";
        try {
            if (!enabled) {
                if (paused.isPresent()) {
                    gateway.clearOverride();
                    action = "CLEAR_OVERRIDE (MSRL disabled)";
                }
            } else if (state == HealthState.HEALTHY) {
                lastKnownGood = current;
                if (paused.isPresent()) {
                    if (!props.dryRun()) {
                        gateway.clearOverride();
                    }
                    action = "CLEAR_OVERRIDE";
                }
            } else {
                int rK = estimateKeda(current);
                rKeda = rK;
                int rPrev = paused.orElse(current);
                int rSec = secReplicas.orElse(0);
                int t = policy.compute(state, rK, rPrev, lastKnownGood, rSec);
                requireInBounds(t);
                target = t;
                if (!paused.equals(Optional.of(t))) {
                    action = "PAUSE_AT_" + t;
                    if (props.dryRun()) {
                        result = "DRY_RUN";
                    } else {
                        gateway.pauseAt(t);
                    }
                }
                if (state == HealthState.RECOVERING && t == rK) {
                    evaluator.completeRecovery();
                    if (!props.dryRun()) {
                        gateway.clearOverride();
                    }
                    action += " + RECOVERY_COMPLETE";
                }
            }
        } catch (Exception e) {
            actuatorErrors.increment();
            result = "ERROR: " + e.getMessage();
            log.error("Actuation failed: {}", e.getMessage());
        }

        if (!"NONE".equals(action) || result.startsWith("ERROR")) {
            audit.record(new AuditRecord(now, source, state.name(), anomaly.name(), valueOf(sample),
                    current, rKeda, target, action, result));
        }

        publish(now, sample, state, anomaly, current, target);
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
        log.warn("MSRL override {}", enabled ? "ENABLED" : "DISABLED (kill switch)");
    }

    public StatusSnapshot status() {
        return snapshot;
    }

    private int estimateKeda(int current) {
        if (lastGoodValue == null) {
            return current;
        }
        int r = (int) Math.ceil(lastGoodValue / props.targetValuePerReplica());
        return Math.max(props.minReplicas(), Math.min(props.maxReplicas(), r));
    }

    private void requireInBounds(int target) {
        if (target < props.minReplicas() || target > props.maxReplicas()) {
            throw new IllegalArgumentException("Target " + target + " outside ["
                    + props.minReplicas() + "," + props.maxReplicas() + "]");
        }
    }

    private static Double valueOf(MetricSample s) {
        return s.ok() ? s.value() : null;
    }

    private void publish(Instant now, MetricSample sample, HealthState state, Anomaly anomaly,
                         int current, Integer target) {
        long age = sample.ok() ? Duration.between(sample.timestamp(), now).getSeconds() : -1;
        stateGauge.set(state.ordinal());
        currentGauge.set(current);
        targetGauge.set(target != null ? target : current);
        ageGauge.set(Math.max(age, 0));
        this.snapshot = new StatusSnapshot(now, source, state, anomaly, sample.ok() ? sample.value() : Double.NaN,
                sample.ok(), age, current, target, enabled);
    }
}