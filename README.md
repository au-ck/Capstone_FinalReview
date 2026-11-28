# Event-Driven Workload Scaling with Metric Source Reliability

> **Capstone Project (Cluster A — Software Systems Engineering)**  
> **Portal Use-Case ID:** `CLOUD-128` | **Team No.:** `C2R-66` | **Academic Year:** 2026–2027  
> **Institution:** Department of Computer Science and Engineering, Koneru Lakshmaiah Education Foundation (KLEF / KL University)  
> **Faculty Guide:** Dr. Narendra Babu Pamula (Associate Professor, Dept. of CSE)  
> **Full Report:** [final_report.pdf](./final_report.pdf)

---

## Overview

Event-driven autoscaling (Kubernetes HPA + **KEDA**) scales workloads on external signals such as queue depth or stream lag. That only works if the **metric source** is trustworthy. A source can become unreachable, keep returning a stale sample, return a plausible-but-wrong value (e.g. `0` while the backlog grows), or flap between healthy and unhealthy, and each of these can push the autoscaler into an unsafe scale-down.

This project designs a **Metric Source Reliability Layer (MSRL)** that runs **alongside KEDA** (it does not replace it). MSRL:
- **Monitors** each metric source for availability, freshness and plausibility
- **Classifies** health with a four-state machine (persistence thresholds + hysteresis)
- **Applies** state-specific, bounded replica policies (freeze, safe floor, rate-limited recovery)
- **Audits** every intervention and exposes state through Prometheus, Grafana and a React operator dashboard

Planned stack: **Kubernetes**, **KEDA**, **Spring Boot** MSRL service, **MySQL**, **Prometheus**, **Grafana**, **React**, **Docker**, with a Kubernetes chaos tool and metric proxy for fault injection.

> 

### Key Design Highlights

| Aspect | Specification |
|---|---|
| **Health Model** | **4 states:** `HEALTHY`, `DEGRADED`, `FAILED`, `RECOVERING` |
| **Detection Signals** | **3 checks** + optional secondary signal: availability, freshness, plausibility |
| **Core Components** | **5:** monitor, health evaluator, policy engine, Kubernetes actuator, audit/metrics exporter |
| **Fault Scenarios** | **6** (`S1`–`S6`) evaluated against **3 baselines** (`B1`–`B3`) |
| **Architecture Decisions** | **7 ADRs** (`ADR01`–`ADR06`, `ADR08`) |
| **Requirements** | Functional `FR-01`–`FR-14`; quality (ISO/IEC 25010); security `REQ-S-01`–`REQ-S-06` |
| **Relationship to KEDA** | Complementary. Pass-through when `HEALTHY`; override only when protection is needed |
| **Measured Results** | **None yet.** Hypotheses `H1`–`H3` pending experiments |

---

## System Architecture

```text
Event Producer / Load Generator
        │
        ▼
Event Source (Message Broker / Queue) ──────────────┐ secondary signal
        │                                           │ (consumer CPU / broker lag)
        ▼                                           │
KEDA Scaler ──▶ Horizontal Pod Autoscaler ──▶ Consumer Workload (Deployment)
        ▲
        │  safe-scaling intervention (bounded ScaledObject patch)
        │
┌───────┴─────────────────────────────────────────────────────────────┐
│ Metric Source Reliability Layer (MSRL, Spring Boot)                 │
│  Metric-Source Monitor (availability · freshness · plausibility)    │
│        ▼                                                            │
│  Health Evaluator (4-state machine, persistence + hysteresis)       │
│        ▼                                                            │
│  Safe-Scaling Policy Engine (pass-through · freeze · floor · ramp)  │
│        ▼                                                            │
│  Kubernetes Actuator (validated, idempotent ScaledObject patch)     │
└───────┬─────────────────────────────────────────────────────────────┘
        ▼
Audit Log + Metrics Exporter
        ├──▶ MySQL (state transitions, scaling decisions)
        ├──▶ Prometheus ──▶ Grafana (source health, replicas, interventions)
        └──▶ Spring Boot REST API ──▶ React Operator Dashboard

Configuration: polling interval Δ · A_max · plausibility bounds · persistence
thresholds · safe replica floor · r_max · recovery rate limits
```

### Design Principles & ADRs (`ADR01` – `ADR08`)

| ADR | Decision | Alternatives Compared | Trade-off / Risk |
|---|---|---|---|
| `ADR01` | Run MSRL **alongside** KEDA; pass through when `HEALTHY` | Replace KEDA vs complement | Controller coordination must be tested |
| `ADR02` | Four-state health model | Binary healthy/unhealthy | Threshold tuning required |
| `ADR03` | Availability + freshness + plausibility + optional secondary signal | Availability-only | Secondary signal may be unavailable or correlated |
| `ADR04` | Bounded **safe replica floor** during `FAILED` | Scale to zero | Extra replica-seconds |
| `ADR05` | `RECOVERING` with hysteresis and rate limits | Immediate resume | Recovery takes longer |
| `ADR06` | Prometheus metrics + audit records + dashboard | Logs only | Storage/monitoring overhead |
| `ADR08` | MySQL audit store for transitions and decisions | No persistence | Schema/implementation to be confirmed |

### Architecture Alternatives

| Alternative | Decision |
|---|---|
| A. Plain KEDA | Retained as baseline **B1** |
| B. KEDA built-in fallback | Retained as baseline **B2** |
| C. KEDA + MSRL | **Selected**, evaluated as **B3** |
| D. Replace KEDA with a custom autoscaler | Rejected (duplicates mature scaling behavior) |

---

## Health-State Model & Safe-Scaling Policies

| State | Meaning | Policy |
|---|---|---|
| `HEALTHY` | Source trusted | Pass through KEDA target; record last-healthy replica count |
| `DEGRADED` | Persistent anomaly | **Freeze scale-down**, still allow scale-up |
| `FAILED` | Source untrusted | Hold a **bounded safe floor**, optionally informed by a secondary signal |
| `RECOVERING` | Consecutive healthy samples seen | Resume metric-driven scaling under **up/down rate limits** |

Illustrative policy logic (not executable deployment code), where `rK_t` is KEDA's requested replica count:

```text
HEALTHY     →  r_t = rK_t
DEGRADED    →  r_t = max(rK_t, r_{t-1})
FAILED      →  r_t = min(r_max, max(r_floor, r_sec))
RECOVERING  →  r_t = clamp(rK_t, r_{t-1} − δ_down, r_{t-1} + δ_up)

r_floor = max(r_safe, ceil(α · r_lkg)),   0 < α ≤ 1,  r_safe ≥ 1
All targets are bounded by r_max.
```

| Symbol | Meaning |
|---|---|
| `r_lkg` | Last known good replica count |
| `r_safe` | Minimum safe replica count |
| `r_sec` | Replica estimate from secondary signal (0 if unavailable) |
| `r_max` | Hard replica ceiling |
| `α` | Fraction of last-known-good capacity retained |
| `δ_up`, `δ_down` | Per-interval recovery step limits |

A new anomaly during `RECOVERING` returns the source to `FAILED`. Thresholds and coefficients are **workload-specific**, not universal constants.

### Detection Signals

| Signal | Failure Detected | Expected Response |
|---|---|---|
| Availability | Consecutive retrieval failures ≥ `Nu` | Raise anomaly; move toward `DEGRADED`/`FAILED` |
| Freshness | Sample age > `A_max` | Mark stale; do not trust for scale-down |
| Plausibility | Out-of-bounds value, impossible rate of change, or secondary-signal disagreement | Flag implausible metric |

---

## Component & Interface Contracts

### Components (Module Map)

| # | Component | Responsibility | Objective |
|---:|---|---|---|
| 1 | Metric-source monitor | Poll source every Δ; record value, source timestamp, retrieval status | O1 |
| 2 | Anomaly detector | Availability, freshness, plausibility, secondary-signal checks | O1 |
| 3 | Health evaluator | Maintain 4-state machine with hysteresis | O2 |
| 4 | Safe-scaling policy engine | Compute state-dependent replica target | O3 |
| 5 | Kubernetes actuator | Apply/remove bounded override via Kubernetes API / KEDA `ScaledObject` | O3 |
| 6 | Audit & metrics exporter | Persist transitions/actions; export Prometheus metrics | O4 |
| 7 | React operator dashboard | Source health, replica counts, anomaly traces, audit history | O4 |

### Per-Source Configuration

| Field | Description |
|---|---|
| Source endpoint / adapter | Metric source and its monitoring adapter |
| `Δ` (polling interval) | How often the source is polled |
| `A_max` | Maximum acceptable sample age |
| `Nu` | Consecutive failures before unavailability |
| Plausibility limits | Bounds, max rate of change, secondary-signal tolerance |
| Persistence thresholds | Samples needed to change state (hysteresis) |
| `r_safe`, `α`, `r_max` | Safe floor parameters and replica ceiling |
| `δ_up`, `δ_down` | Recovery rate limits |

### Policy Decision Record (Audit)

Observed value + timestamp · evaluated health state · anomaly reason · previous replica count · KEDA-requested count · selected target · action result · event time.

### Data Requirements

| Symbol | Description | Use |
|---|---|---|
| `m_t` | Metric value at time *t* (e.g. queue depth) | Demand estimate, plausibility |
| `τ_t` | Sample timestamp | Freshness |
| `ok_t` | Retrieval success indicator | Availability |
| `c_t` | Consecutive failure counter | Unavailability detection |
| `u_t` | Independent secondary signal (optional) | Cross-check |
| `rK_t` | Replica count requested by KEDA | Normal scaling target |

### Proposed Observability Outputs

Prometheus metrics for source availability, freshness, plausibility failures, state transitions, policy decisions and actuator errors; Grafana panels for source health over time, workload demand, replica history and intervention events. *Final metric names must be aligned with the implemented code.*

---

## Fault-Injection Evaluation Plan

### Scenarios (`S1`–`S6`) vs Baselines (`B1`–`B3`)

| ID | Fault Mode | Expected Safe Behavior |
|---|---|---|
| `S1` | Hard outage | Detect failure; hold safe replica floor |
| `S2` | Network delay / packet loss | Detect stale/delayed samples; freeze scale-down |
| `S3` | Frozen readings | Reject old samples even if endpoint responds |
| `S4` | Falsified zero while backlog grows | Plausibility / secondary signal prevents unsafe scale-down |
| `S5` | Flapping source | Hysteresis prevents state and replica oscillation |
| `S6` | Outage during load burst | Maintain capacity while backlog increases |

**Baselines:** `B1` plain KEDA · `B2` KEDA fallback · `B3` KEDA + MSRL

### Planned Measures & Analysis
- **Measures:** detection delay, availability (messages processed within deadline), p95 latency, recovery time, unsafe scale-down count, replica-seconds, MSRL overhead
- **Method:** same workload/load profile (steady, ramp, burst) for B1–B3; one fault at a time; repeated runs with randomized start offsets; mean ± 95% CI; Mann–Whitney U; sensitivity analysis over `Nd`, `Nf`, `Kr`, `α`

### Hypotheses (unproven until measured)
- **H1:** Under `S1`–`S4`, B3 sustains higher availability than B1 and B2.
- **H2:** Under `S5`, B3 recovers without oscillatory scaling.
- **H3:** B3's extra replica-seconds over B1 stay bounded by `r_max` and the safe floor.

---

## Verification Suite (`T-MON` – `T-EVAL`)

Verification is organised at four levels: unit, state-machine, integration (Kubernetes/KEDA) and end-to-end fault injection. Each test defines its initial state, injected fault, expected health state, expected replica behavior and evidence record, so results are reproducible and traceable to requirements.

### Test Specification

| Test ID | Level | Setup / Injected Fault | Expected Health State | Expected Replica Behavior (Pass Criterion) | Requirements |
|---|---|---|---|---|---|
| `T-MON` | Unit | Outage, delayed, stale and falsified-value samples fed to the detectors | Anomaly flag raised per signal (availability / freshness / plausibility) | Detector output matches oracle for every sample; counters (`c_t`) increment correctly | `FR-01`–`FR-05` |
| `T-STATE` | State machine | Normal → degradation → failure → recovery sequence; anomaly during recovery | `HEALTHY → DEGRADED → FAILED → RECOVERING → HEALTHY`; relapse returns to `FAILED` | Transitions occur only after persistence thresholds; no flapping within hysteresis window | `FR-06`–`FR-07` |
| `T-POL` | Unit + integration | One policy case per state; KEDA requesting low/high targets | Matches active state | `HEALTHY`: `r_t = rK_t`; `DEGRADED`: no scale-down; `FAILED`: `r_t ≥ r_floor`; `RECOVERING`: step ≤ `δ_up`/`δ_down`; always `r_t ≤ r_max` | `FR-08`–`FR-11` |
| `T-SEC` | Security / actuator safety | Unknown resource ID, invalid config, out-of-range target, unauthorized API call | n/a | Every such request rejected and written to the audit log; RBAC limited to configured namespace/resources | `REQ-S-01`–`REQ-S-06` |
| `T-UI` | Usability walkthrough | Operator asked to find a failed source, explain a blocked scale-down, judge when recovery is safe | n/a | Operator completes all three tasks using only dashboard data (state, replicas, anomaly trace, audit trail) | `FR-12`–`FR-14` |
| `T-EVAL` | End-to-end fault injection | `S1`–`S6` against `B1`, `B2`, `B3` under steady, ramp and burst load | Per scenario (see table above) | Compare availability, p95 latency, recovery time, unsafe scale-downs, replica-seconds; 95% CI, Mann–Whitney U | `REQ-EVAL-01`–`06` |

### Execution & Evidence

| Item | Definition |
|---|---|
| **Backend tests** | `mvn test` in the Spring Boot module (JUnit) for `T-MON`, `T-STATE`, `T-POL` |
| **Containerized environment** | `docker compose up` brings up the full stack for integration and UI review |
| **Fault injection** | Chaos tool + metric proxy that can delay, freeze, zero or drop the metric source (`S1`–`S6`) |
| **Evidence artefacts** | Test reports, raw run logs, state-transition traces, replica timelines, audit-log exports, Grafana screenshots |
| **Result reporting rule** | Only measured values from retained raw runs are reported; hypotheses `H1`–`H3` are confirmed or rejected from that data |

---

## Security & Privacy

- **Dedicated service account** with namespace-scoped least-privilege RBAC (`REQ-S-01`)
- Actuator modifies **only** configured KEDA/scaling resources (`REQ-S-02`)
- No secrets in source, images or audit logs (`REQ-S-03`)
- Every override, transition and rejected action audited (`REQ-S-04`)
- Replica targets validated against `[r_min, r_max]` before actuation (`REQ-S-05`)
- Authenticated dashboard/API access (`REQ-S-06`)
- Idempotent actuation, bounded retries/timeouts; an MSRL crash must not leave an unbounded override
- **No personal data** required; logs must avoid message payloads
- **UN SDG 9** (resilient infrastructure): contextual alignment only, not a measured contribution

---

## Known Limitations & Prioritized Next Work

### Current Boundaries
- Design-stage; no experimental validation and no production deployment evidence
- Planned evaluation: one cluster, one broker, synthetic workloads
- Thresholds, safe floor and secondary-signal quality strongly affect detection accuracy and cost
- KEDA fallback/pause behavior and `ScaledObject` fields must be verified against the deployed version
- HA, multi-cluster operation, backup and disaster recovery are not established
- Dashboard is a Figma/React **prototype**, not a deployed interface

### Future Work Roadmap
1. **Priority 1:** Complete the MSRL service with unit tests for detectors, state transitions and policies
2. **Priority 2:** Integrate with a version-pinned Kubernetes + KEDA environment; verify RBAC, idempotency, override cleanup
3. **Priority 3:** Run `S1`–`S6` against `B1`–`B3` with repetitions; analyze availability, latency, recovery, replica-seconds
4. **Priority 4:** Operator usability walkthrough; deployment, monitoring, backup and rollback documentation
5. **Priority 5:** Multi-source correlation, multiple brokers/workloads, production safeguards


## Team Contributions (`Team C2R-66`)

| Team Member | Roll No. | Owned Objectives | Core Engineering Contributions |
|---|---|---|---|
| **Sai Harshitha Puvvada** *(Lead)* | `2300032838` | `O2`, `O5` | Coordination, planning, overall architecture, requirements, documentation |
| **Pullamsetty Narendra** | `2300031050` | `O4` | MSRL design, metric-source monitoring, health-state evaluation |
| **Avinash Manikonda** | `2300031367` | `O1` | Safe-scaling policies, Kubernetes/KEDA integration, recovery mechanisms |
| **Maddineni Naga Chaitanya Krishna** | `2300031371` | `O3` | Prometheus/Grafana observability, fault-injection planning, evaluation and testing documentation |


---

## References

1. C. Qu, R. N. Calheiros, and R. Buyya, "Auto-scaling web applications in clouds: A taxonomy and survey," *ACM Comput. Surv.*, vol. 51, no. 4, Art. 73, 2018.
2. M.-N. Tran, D.-D. Vu, and Y. Kim, "A survey of autoscaling in Kubernetes," *Proc. ICUFN*, 2022.
3. L. Mas Ruíz et al., "Autoscaling pods on an on-premise Kubernetes infrastructure QoS-aware," *IEEE Access*, vol. 10, pp. 33083–33094, 2022.
4. S. Burroughs et al., "Towards autoscaling with guarantees on Kubernetes clusters," *Proc. ACSOS-C*, 2021, pp. 295–296.
5. H. Hamzeh and P. Vahdatian, "MAS-H²: A hierarchical multi-agent system for holistic cloud-native autoscaling," *arXiv:2603.07607*, Mar. 2026.
6. A. Al-Said Ahmad and P. Andras, "Scalability resilience framework using application-level fault injection for cloud-based software services," *J. Cloud Comput.*, vol. 11, Art. 1, 2022.
7. Z. Chen, M. Goudarzi, and A. N. Toosi, "Resilience evaluation of Kubernetes in cloud-edge environments via failure injection," *arXiv:2507.16109*, Jul. 2025.
8. V. D. G. Nandigam, "Chaos engineering: Stress-testing microservices for resilience," *IJRCAIT*, vol. 7, no. 2, pp. 1993–2004, 2024.
9. U. Faseeha et al., "Observability in microservices: An in-depth exploration of frameworks, challenges, and deployment paradigms," *IEEE Access*, vol. 13, pp. 72011–72039, 2025.
10. KEDA Project, "KEDA documentation: Scaling deployments (fallback, pausing autoscaling)," https://keda.sh/docs/ (accessed Oct. 2026).
11. ISO/IEC 25010 (quality attributes); Kubernetes, Prometheus and Grafana documentation.
