# Ticket_Forge High-Concurrency Event Ticketing Platform

A BookMyShow / Ticketmaster style platform built with **React (TypeScript)** and **Spring Boot (Java 21)**, designed to survive a flash sale where thousands of users fight for the same limited seats at the same instant.

The goal is to learn system design by building: every module below exists because the problem demands it, not as a checklist item.

---

## 1. Problem Statement

- An organizer publishes an event with a fixed number of seats.
- Tickets go on sale at a fixed time. Traffic spikes 100x within seconds.
- The system must guarantee:
  - **No double booking** of a seat, ever.
  - **Fair access** (no bots hoarding, no one skipping the queue).
  - **Graceful degradation** when payments or downstream services fail.
  - **Fast browsing** even while bookings are hammering the write path.

### Non-functional targets (adjust as you go)

| Concern | Target |
|---|---|
| Concurrent users during a drop | 10,000+ |
| Seat map read latency (p95) | < 100 ms |
| Seat hold latency (p95) | < 200 ms |
| Double bookings | 0 |
| Seat hold duration | 5 minutes |
| Availability of browse path | 99.9% |

---

## 2. Core System Design Modules (14)

| # | Module | Purpose in this project | Tooling |
|---|---|---|---|
| 1 | API Gateway | Single entry point, routing, request validation | Spring Cloud Gateway |
| 2 | Load Balancer | Spread traffic across service instances | Spring Cloud LoadBalancer, Nginx |
| 3 | AuthN / AuthZ | Users, organizers, admins with roles | Spring Security, OAuth2 Resource Server (JWT) |
| 4 | Rate Limiting | Stop bots from hoarding tickets | Gateway `RequestRateLimiter` (Redis token bucket) |
| 5 | Caching | Event pages and seat maps | Redis, Spring Cache (`@Cacheable`), cache-aside |
| 6 | DB Replication and Sharding | Scale reads and writes | PostgreSQL read replicas, shard by `eventId` |
| 7 | Distributed Locking | Temporary seat holds with TTL | Redisson, Redis `SET NX PX` |
| 8 | Message Queue | Decouple booking, notifications, analytics | Apache Kafka, Spring Kafka |
| 9 | Virtual Waiting Room | Admit users at a controlled rate | Redis sorted set, admission tokens |
| 10 | Saga + Idempotency | Booking, payment, confirmation with rollback | Orchestrator service, idempotency keys |
| 11 | Search | Find events by city, date, artist, category | Elasticsearch, Spring Data Elasticsearch |
| 12 | Notification Service | Email, SMS, push with retries and DLQ | Kafka consumers, retry topics |
| 13 | Circuit Breaker and Retries | Protect against slow or failing payment provider | Resilience4j |
| 14 | Observability | Tracing, metrics, logs | Actuator, Micrometer, OpenTelemetry, Prometheus, Grafana, Loki |

### Bonus modules

- **CDN** for posters and static assets.
- **CQRS** to separate the booking write model from the browse read model.
- **Service discovery** (Eureka or Consul) and **centralized config** (Spring Cloud Config).
- **WebSockets / SSE** for live seat availability.
- **Outbox pattern** for reliable event publishing from the DB.

---

## 3. High-Level Architecture

```
                         +------------------+
   React SPA  ---------> |   CDN (static)   |
       |                 +------------------+
       v
+---------------+     +---------------------+
|  API Gateway  | --> |   Auth Service      |
| rate limiting |     +---------------------+
| JWT validate  |
+------+--------+
       |
       +--> Waiting Room Service ---> Redis (queue, admission tokens)
       |
       +--> Event Catalog Service --> Postgres + Elasticsearch + Redis cache
       |
       +--> Inventory (Seat) Service --> Redis (locks, holds) + Postgres (shards)
       |
       +--> Booking Service (Saga orchestrator) --> Postgres
       |         |
       |         +--> Payment Service --> (mock gateway) [circuit breaker]
       |
       +--> Notification Service <-- Kafka
                                     ^
              Booking / Inventory / Payment publish events
```

### Services

| Service | Responsibility | Owns |
|---|---|---|
| `gateway` | Routing, rate limit, JWT check, CORS | none |
| `auth-service` | Register, login, token issue/refresh | users, roles |
| `event-service` | Event CRUD, venues, search indexing | events, venues |
| `inventory-service` | Seat map, seat holds, release | seats, holds |
| `waiting-room-service` | Queue users, issue admission tokens | queue state (Redis) |
| `booking-service` | Saga orchestration, order lifecycle | bookings, saga state |
| `payment-service` | Talks to mock payment provider | payments |
| `notification-service` | Email, SMS, push | notification log |

Rule: **each service owns its data.** No cross-service table joins.

---

## 4. Key Flows

### 4.1 Browse flow (read-heavy)

1. React requests event list or seat map through the gateway.
2. Event service checks Redis (cache-aside). On miss, reads from a **read replica**, then populates cache.
3. Search queries hit Elasticsearch, never Postgres.
4. Seat availability updates are pushed over WebSocket/SSE and patched into the client cache.

### 4.2 Waiting room flow

1. When an event's sale starts, users hit `POST /waiting-room/{eventId}/join`.
2. Service adds them to a Redis sorted set (score = join timestamp).
3. A scheduler admits N users per second by issuing a short-lived signed **admission token**.
4. The client polls (or subscribes) for its position, and receives the token when admitted.
5. Inventory and booking endpoints require a valid admission token during a sale.

### 4.3 Seat hold flow (the critical section)

1. User picks seats. Client calls `POST /events/{id}/holds` with seat IDs.
2. Inventory service attempts to acquire a Redis lock per seat: `SET seat:{eventId}:{seatId} {holdId} NX PX 300000`.
3. If any seat fails, **release the ones already acquired** and return `409 Conflict`.
4. On success, persist the hold in Postgres with `expires_at` and return `holdId`.
5. A scheduled job (and Redis key expiry) frees expired holds and publishes `SeatReleased`.
6. The DB row has `@Version` (optimistic locking) as a **second line of defence** behind the Redis lock.

### 4.4 Booking saga

```
Create Booking (PENDING)
   -> Validate hold still active
   -> Charge payment (idempotency key = bookingId)
   -> Confirm seats (HELD -> SOLD)
   -> Mark booking CONFIRMED
   -> Publish BookingConfirmed (notification, analytics)

Failure at any step -> compensate:
   payment failed  -> release hold, mark FAILED
   confirm failed  -> refund payment, release hold, mark FAILED
```

- Orchestrator persists saga state after every step so it can **resume after a crash**.
- Every command carries an **idempotency key**; retries never double charge.
- Events are published via the **transactional outbox** so DB state and Kafka never diverge.

### 4.5 Notification flow

1. Notification service consumes `BookingConfirmed` / `BookingFailed` from Kafka.
2. On failure, message goes to `notifications.retry.1m`, then `.5m`, then `notifications.dlq`.
3. A small admin endpoint lets you inspect and replay the DLQ.

---

## 5. Data Design

### 5.1 Core tables (simplified)

```sql
-- inventory-service
CREATE TABLE seat (
  id            BIGSERIAL PRIMARY KEY,
  event_id      BIGINT NOT NULL,
  section       VARCHAR(20) NOT NULL,
  row_label     VARCHAR(10) NOT NULL,
  seat_number   INT NOT NULL,
  price_cents   INT NOT NULL,
  status        VARCHAR(10) NOT NULL,   -- AVAILABLE | HELD | SOLD
  version       BIGINT NOT NULL DEFAULT 0,
  UNIQUE (event_id, section, row_label, seat_number)
);

CREATE TABLE seat_hold (
  id          UUID PRIMARY KEY,
  event_id    BIGINT NOT NULL,
  user_id     BIGINT NOT NULL,
  expires_at  TIMESTAMPTZ NOT NULL,
  status      VARCHAR(10) NOT NULL      -- ACTIVE | EXPIRED | CONVERTED | RELEASED
);

-- booking-service
CREATE TABLE booking (
  id               UUID PRIMARY KEY,
  user_id          BIGINT NOT NULL,
  event_id         BIGINT NOT NULL,
  hold_id          UUID NOT NULL,
  status           VARCHAR(15) NOT NULL, -- PENDING | CONFIRMED | FAILED | CANCELLED
  idempotency_key  VARCHAR(64) NOT NULL UNIQUE,
  created_at       TIMESTAMPTZ NOT NULL
);

CREATE TABLE outbox_event (
  id            UUID PRIMARY KEY,
  aggregate_id  UUID NOT NULL,
  type          VARCHAR(50) NOT NULL,
  payload       JSONB NOT NULL,
  published     BOOLEAN NOT NULL DEFAULT FALSE,
  created_at    TIMESTAMPTZ NOT NULL
);
```

### 5.2 Sharding and replication

- **Shard key:** `event_id` for seat, hold, and booking data. A hot event stays on one shard, which keeps its seat transactions local.
- **Hot-shard risk:** one mega-event can overload its shard. Mitigation ideas: dedicated shard for flagged events, or move seat state fully into Redis during the sale and write behind to Postgres.
- **Reads:** route browse queries to replicas using `AbstractRoutingDataSource` (`@Transactional(readOnly = true)` selects the replica).
- **Replica lag:** never read seat availability for a booking decision from a replica.

### 5.3 Redis key design

| Key | Type | Purpose | TTL |
|---|---|---|---|
| `event:{id}` | string/JSON | Cached event page | 5 min |
| `seatmap:{eventId}` | hash | Seat status snapshot | 5 s |
| `seat:{eventId}:{seatId}` | string | Seat hold lock (value = holdId) | 5 min |
| `wr:queue:{eventId}` | sorted set | Waiting room queue | until sale end |
| `wr:admit:{eventId}:{userId}` | string | Admission token | 10 min |
| `rl:{userId or ip}` | string | Rate limit bucket | rolling |
| `idem:{key}` | string | Idempotency record | 24 h |

---

## 6. API Surface (sketch)

| Method | Path | Notes |
|---|---|---|
| POST | `/auth/register`, `/auth/login`, `/auth/refresh` | refresh token in httpOnly cookie |
| GET | `/events?city=&date=&q=` | served by Elasticsearch |
| GET | `/events/{id}` | cached |
| GET | `/events/{id}/seats` | cached snapshot plus live updates |
| POST | `/waiting-room/{eventId}/join` | returns queue position |
| GET | `/waiting-room/{eventId}/status` | position or admission token |
| POST | `/events/{id}/holds` | requires admission token |
| DELETE | `/holds/{holdId}` | manual release |
| POST | `/bookings` | requires `Idempotency-Key` header |
| GET | `/bookings/{id}` | booking status |
| WS | `/ws/events/{id}/seats` | live seat status stream |

Errors use RFC 7807 `ProblemDetail`. Generate the OpenAPI spec with springdoc and generate TypeScript client types from it.

---

## 7. Backend Best Practices (Spring Boot)

### Structure

```
booking-service/
  src/main/java/com/example/booking/
    api/            # controllers, request/response DTOs
    domain/         # entities, value objects, domain services
    application/    # use cases, saga steps
    infrastructure/ # repositories, Kafka, Redis, HTTP clients
    config/         # @ConfigurationProperties, beans
  src/main/resources/
    db/migration/   # Flyway scripts
    application.yml
```

### Rules

- **Layering:** controller -> service -> repository. Controllers stay thin.
- **DTOs at the boundary.** Never return JPA entities. Use records for DTOs, MapStruct for mapping.
- **Validation:** Bean Validation on DTOs, one global `@RestControllerAdvice` for errors.
- **Configuration:** `@ConfigurationProperties` with validation, profiles for dev/test/prod, secrets from env or a vault, never from Git.
- **Dependency injection:** constructor injection only.
- **Transactions:** `@Transactional` on service methods, kept small. Never hold a DB transaction open across a remote call.
- **Database:** Flyway for migrations, `ddl-auto=validate`, watch for N+1 (use fetch joins or projections), index every foreign key and hot filter.
- **Concurrency:** Redis lock first, `@Version` optimistic locking second, unique constraints as the last safety net.
- **Resilience:** explicit timeouts on every outbound call, Resilience4j circuit breaker, retry with exponential backoff and jitter, bulkheads for the payment client.
- **Idempotency:** `Idempotency-Key` header stored with the response; replays return the stored result.
- **Messaging:** at-least-once delivery means consumers must be idempotent. Use the outbox pattern for producers.
- **Threading:** enable virtual threads (`spring.threads.virtual.enabled=true`) for I/O-bound services.
- **Security:** stateless JWT, short access token lifetime, method security with `@PreAuthorize`, CORS locked to known origins, no secrets in logs.
- **Logging:** structured JSON logs with `traceId` and `userId` in MDC. Never log PII or tokens.

### Testing

| Level | Tooling |
|---|---|
| Unit | JUnit 5, Mockito, AssertJ |
| Slice | `@WebMvcTest`, `@DataJpaTest` |
| Integration | Testcontainers (Postgres, Redis, Kafka) |
| Contract | Spring Cloud Contract or Pact |
| Concurrency | multi-threaded test: N threads hold the same seat, assert exactly one wins |
| Load | k6 or Gatling |

---

## 8. Frontend Best Practices (React)

### Stack

- React 18+, TypeScript (strict), Vite
- **TanStack Query** for server state
- **Zustand** (or Redux Toolkit) for client-only state, such as selected seats
- React Router with route-level code splitting (`React.lazy`)
- React Hook Form plus Zod for forms
- Tailwind or CSS Modules
- Vitest, React Testing Library, MSW for API mocks, Playwright for end-to-end

### Structure

```
src/
  app/              # providers, router, global error boundary
  features/
    auth/
    events/
    seat-selection/
    waiting-room/
    checkout/
  shared/
    api/            # generated client, fetch wrapper
    ui/             # design system components
    hooks/
    lib/
```

### Rules

- **Server state vs client state:** never copy server data into a store. Query cache is the source of truth.
- **Types from the contract:** generate API types from the OpenAPI spec so frontend and backend cannot drift.
- **Real-time:** a `useSeatStream(eventId)` hook receives WebSocket updates and patches the TanStack Query cache.
- **Optimistic UI:** mark seats as selected instantly, roll back on `409`.
- **Hold timer:** countdown driven by the server's `expiresAt`, not by client time alone. Handle expiry by returning the user to seat selection with a clear message.
- **Waiting room UX:** show position and estimated wait, reconnect gracefully, never auto-refresh in a way that loses queue position.
- **Auth:** access token in memory, refresh token in an httpOnly secure cookie, silent refresh on `401`.
- **Resilience:** error boundaries per feature, retry with backoff for idempotent GETs, show clear states for loading, empty, and error.
- **Performance:** memoize the seat grid (`React.memo`), virtualize large seat maps or render them on canvas/SVG, avoid re-rendering the whole map on a single seat change.
- **Accessibility:** keyboard-navigable seat selection, ARIA labels (`Row C, Seat 12, available`), colour is never the only status indicator.

### Optional: animations with react-spring

- Smooth seat state transitions (available to held to sold)
- Hold timer pulse as expiry nears
- Waiting room position changes
- Respect `prefers-reduced-motion`

---

## 9. Observability

- **Metrics (Micrometer to Prometheus):** request rate, error rate, latency histograms, Kafka consumer lag, Redis lock contention, hold success rate, circuit breaker state, saga outcomes.
- **Tracing (OpenTelemetry):** one trace per booking spanning gateway, inventory, booking, payment, and Kafka consumers.
- **Logs:** centralized (Loki or ELK), correlated by `traceId`.
- **Dashboards:** one "flash sale" dashboard showing queue length, admission rate, holds per second, conversion, and error budget.
- **Alerts:** DLQ depth, consumer lag, payment circuit open, p95 latency breach.

---

## 10. Local and Deployment Setup

### docker-compose services

`postgres` (primary + replica), `redis`, `kafka` (KRaft), `elasticsearch`, `prometheus`, `grafana`, `loki`, `otel-collector`, `nginx`.

### Later stages

- Containerize every service (Jib or Dockerfile with layered jars).
- Kubernetes manifests with HPA on CPU and custom metrics (queue length).
- CI: build, test with Testcontainers, scan dependencies, push images.
- Config and secrets via Kubernetes ConfigMaps and Secrets.

---

## 11. Build Roadmap

Each phase should be motivated by a failure you observe in the previous one.

| Phase | Goal | Modules touched |
|---|---|---|
| 1 | Vertical slice: one event, seat map, hold with Redis lock, booking row in Postgres | 5, 7, 3 |
| 2 | Load test with k6 (1,000 concurrent users on the same seats). Prove zero double bookings | 7, 14 |
| 3 | Split into services behind the gateway, add auth and rate limiting | 1, 2, 3, 4 |
| 4 | Add Kafka, outbox, and the notification service with retry and DLQ | 8, 12 |
| 5 | Booking saga with mock payment, idempotency keys, circuit breaker | 10, 13 |
| 6 | Elasticsearch search and cache-aside for browse paths | 5, 11 |
| 7 | Read replicas and sharding by `eventId` | 6 |
| 8 | Virtual waiting room and admission tokens | 9 |
| 9 | Observability stack and the flash-sale dashboard | 14 |
| 10 | WebSocket live seat updates, CQRS read model, CDN, Kubernetes | bonus |

### Phase-wise details

Rule for every phase: do not start the next one until the **exit criteria** are met. Write down what broke and why in a `docs/phase-notes.md` file as you go.

---

#### Phase 1: Vertical slice (single service, single event)

**Goal:** prove the core idea works end to end with the least amount of infrastructure.

**Build**
- Spring Boot monolith (`ticketing-app`) with Postgres and Redis via docker-compose.
- Entities: `Event`, `Seat`, `SeatHold`, `Booking`. Flyway migrations.
- Endpoints: `GET /events/{id}/seats`, `POST /events/{id}/holds`, `POST /bookings`.
- Seat hold using Redis `SET NX PX` (Redisson later). `@Version` on `Seat`.
- Basic JWT login (Spring Security) with two roles: `USER`, `ADMIN`.
- React app (Vite + TypeScript): event page, seat grid, select seats, hold, confirm.

**Tests and proof**
- Unit tests for hold and release logic.
- A multi-threaded integration test: 50 threads try to hold the same seat, exactly one succeeds.

**Exit criteria**
- [ ] A user can log in, hold seats, and book them from the UI.
- [ ] Concurrency test passes consistently (run it 20 times).
- [ ] Holds expire after 5 minutes and seats return to `AVAILABLE`.

**Modules:** 3 (auth), 5 (caching basics), 7 (distributed lock)

---

#### Phase 2: Load test and prove correctness

**Goal:** find out where the slice breaks before adding any complexity.

**Build**
- k6 scripts: (a) browse seat map, (b) 1,000 virtual users racing for 100 seats, (c) mixed browse and book.
- Prometheus and Grafana with Actuator and Micrometer metrics.
- Custom metrics: `seat_hold_attempts`, `seat_hold_success`, `seat_hold_conflict`, `lock_wait_time`.

**Tests and proof**
- After each run, a SQL check: no seat has more than one confirmed booking.
- Record p50/p95/p99 latency, error rate, and throughput as your **baseline**.

**Exit criteria**
- [ ] Zero double bookings across 3 consecutive load runs.
- [ ] Baseline numbers and bottleneck notes written down (DB connections? lock contention? serialization?).

**Modules:** 14 (observability basics)

---

#### Phase 3: Split services, gateway, auth, rate limiting

**Goal:** introduce service boundaries and a protected entry point.

**Build**
- Split into `auth-service`, `event-service`, `inventory-service`, `booking-service`.
- Spring Cloud Gateway: routing, JWT validation, CORS.
- Gateway rate limiting with Redis token bucket (per user and per IP).
- Load balancing: run 2 instances of `inventory-service` behind Spring Cloud LoadBalancer or Nginx.
- Service discovery (Eureka or Consul) and centralized config if you want the bonus.
- Each service gets its own database schema. No cross-service joins.

**Tests and proof**
- Contract tests between booking and inventory.
- k6 run with a "bot" scenario: one IP sends 500 requests per second and gets `429`.
- Kill one inventory instance mid-test, traffic continues.

**Exit criteria**
- [ ] All traffic enters through the gateway only.
- [ ] Rate limiting verified, legitimate users unaffected.
- [ ] Phase 2 correctness check still passes after the split.

**Modules:** 1, 2, 3, 4

---

#### Phase 4: Kafka, outbox, notifications

**Goal:** decouple side effects from the booking path and make delivery reliable.

**Build**
- Kafka (KRaft) in docker-compose.
- Transactional outbox in `booking-service`: write the event and the booking in one DB transaction, a relay publishes to Kafka.
- Topics: `booking.confirmed`, `booking.failed`, `seat.released`.
- `notification-service` consumes events and sends email (use MailHog locally) and a mock SMS.
- Retry topics: `notifications.retry.1m`, `notifications.retry.5m`, then `notifications.dlq`.
- Idempotent consumers (dedupe by event ID).
- Small admin endpoint to inspect and replay the DLQ.

**Tests and proof**
- Testcontainers Kafka integration test: confirm a booking, assert exactly one notification.
- Kill the notification service, book 100 tickets, restart it, assert all 100 are delivered once.
- Make the email sender fail, assert messages land in the DLQ after retries.

**Exit criteria**
- [ ] No lost and no duplicate notifications after crash and restart.
- [ ] Booking latency is unaffected by notification slowness.

**Modules:** 8, 12

---

#### Phase 5: Payment, saga, idempotency, resilience

**Goal:** make the booking flow correct under partial failure.

**Build**
- `payment-service` with a **mock gateway** that can be configured to be slow, fail, or time out after charging.
- Saga orchestrator in `booking-service`: `PENDING -> PAYMENT_CHARGED -> SEATS_CONFIRMED -> CONFIRMED`, with compensations (refund, release hold).
- Persist saga state after each step so it can resume after a crash.
- `Idempotency-Key` header on `POST /bookings` and on payment calls. Store key and response in Redis plus DB.
- Resilience4j: timeout, retry with exponential backoff and jitter, circuit breaker, and bulkhead on the payment client.
- Frontend: clear states for pending, confirmed, and failed payment; polling or push for booking status.

**Tests and proof**
- Chaos tests: payment times out after charging, service crashes between steps, duplicate request with the same idempotency key.
- Assert: never charged twice, never a confirmed booking without payment, never a sold seat without a booking.

**Exit criteria**
- [ ] Every chaos scenario ends in a consistent state.
- [ ] Circuit breaker opens when payment fails and closes when it recovers (visible in Grafana).

**Modules:** 10, 13

---

#### Phase 6: Search and caching strategy

**Goal:** make the read path fast and keep it off the primary database.

**Build**
- Index events into Elasticsearch (via Kafka events or the outbox).
- `GET /events?city=&date=&q=` served only from Elasticsearch, with filters and pagination.
- Cache-aside for event pages (TTL 5 minutes) and seat map snapshots (TTL a few seconds).
- Cache invalidation on event update. Protect against cache stampede (single-flight or jittered TTL).
- Frontend: TanStack Query with sensible `staleTime`, debounced search box.

**Tests and proof**
- k6 browse test with 5,000 virtual users: measure DB load before and after caching.
- Verify search results update after an organizer edits an event.

**Exit criteria**
- [ ] Browse p95 under 100 ms at target load.
- [ ] Cache hit ratio above 90% on event pages.

**Modules:** 5, 11

---

#### Phase 7: Replication and sharding

**Goal:** scale the database layer and understand the trade-offs.

**Build**
- Postgres primary plus one read replica.
- `AbstractRoutingDataSource`: `@Transactional(readOnly = true)` goes to the replica.
- Shard seat, hold, and booking data by `event_id` (start with 2 shards using a routing layer in `inventory-service` and `booking-service`).
- Rule: any read that feeds a booking decision goes to the primary or the owning shard, never a replica.

**Tests and proof**
- Simulate replica lag (artificial delay) and show that browse is slightly stale but booking is still correct.
- Run a load test with two hot events and confirm they land on different shards.

**Exit criteria**
- [ ] Reads offloaded to the replica, primary CPU drops measurably.
- [ ] Documented answer to: "What happens when one event is far hotter than all the others?"

**Modules:** 6

---

#### Phase 8: Virtual waiting room

**Goal:** control the surge before it reaches the booking path.

**Build**
- `waiting-room-service` with Redis sorted set (`wr:queue:{eventId}`, score = join time).
- Scheduler admits N users per second by issuing signed, short-lived admission tokens.
- Gateway or inventory validates the admission token on `/holds` and `/bookings` during a sale.
- One active queue entry per user (dedupe across tabs).
- Frontend: waiting room screen with position, estimated wait, and automatic redirect when admitted.

**Tests and proof**
- k6: 10,000 users join at the same second. Downstream services never exceed the configured admission rate.
- A user without a token cannot hold seats (`403`).
- Token expiry and re-queue behaviour verified.

**Exit criteria**
- [ ] Booking path load stays flat while the queue absorbs the spike.
- [ ] Fairness: admission order matches join order.

**Modules:** 9

---

#### Phase 9: Full observability

**Goal:** be able to explain any failure from dashboards and traces alone.

**Build**
- OpenTelemetry across gateway, services, Kafka producers and consumers.
- Prometheus metrics, Grafana dashboards, Loki (or ELK) for logs, all correlated by `traceId`.
- "Flash sale" dashboard: queue length, admission rate, holds per second, hold success rate, conversion rate, saga outcomes, consumer lag, DLQ depth, circuit breaker state.
- Alerts: DLQ depth, consumer lag, payment circuit open, p95 latency breach.

**Tests and proof**
- Inject a failure (slow payment, Redis restart) and diagnose it using only dashboards and traces. Write the post-mortem.

**Exit criteria**
- [ ] One trace shows a full booking from gateway to confirmation notification.
- [ ] Every item in the chaos checklist (section 12) has a visible signal in Grafana.

**Modules:** 14

---

#### Phase 10: Real-time, CQRS, CDN, Kubernetes (bonus)

**Goal:** polish and production-style deployment.

**Build**
- WebSocket (STOMP) or SSE for live seat updates, fed by Kafka `seat.*` events; the React hook patches the query cache.
- CQRS: a denormalized read model for the seat map, updated from events.
- CDN (CloudFront or a local equivalent) for posters and the React build.
- Kubernetes: Deployments, Services, Ingress, ConfigMaps, Secrets, HPA (CPU plus custom metric such as queue length), readiness and liveness probes.
- CI pipeline: build, test with Testcontainers, dependency scan, push images.

**Tests and proof**
- Two browsers open on the same event: one holds a seat, the other sees it change within a second.
- Scale `inventory-service` automatically during a load test.

**Exit criteria**
- [ ] Live seat map works under load without overwhelming the gateway.
- [ ] One-command deploy to a local cluster (kind or minikube).

**Modules:** bonus (WebSockets, CQRS, CDN, service discovery)

---

#### Phase summary checklist

| Phase | Key proof | Done |
|---|---|---|
| 1 | 50-thread test: exactly one winner per seat | [ ] |
| 2 | Zero double bookings under 1,000 users, baseline recorded | [ ] |
| 3 | Gateway-only traffic, rate limit works, instance failure survived | [ ] |
| 4 | No lost or duplicate notifications after crash | [ ] |
| 5 | All saga chaos tests end consistent | [ ] |
| 6 | Browse p95 under 100 ms, cache hit ratio above 90% | [ ] |
| 7 | Replica lag does not affect booking correctness | [ ] |
| 8 | Spike absorbed by the queue, fair ordering | [ ] |
| 9 | Failure diagnosed from dashboards and traces only | [ ] |
| 10 | Live seat updates, autoscaling, one-command deploy | [ ] |

---

## 12. Failure Scenarios to Test (Chaos Checklist)

- Two users hold the same seat at the exact same millisecond.
- Redis restarts mid-sale (what happens to active holds?).
- Payment provider times out after charging (is the retry safe?).
- Booking service crashes between "payment succeeded" and "seats confirmed".
- Kafka is down when a booking confirms (does the outbox recover?).
- A user opens 5 tabs and tries to join the queue 5 times.
- Hold expires while the user is on the payment page.
- Replica lag shows a sold seat as available.
- A bot sends 1,000 requests per second from one IP.
- Notification provider is down for 30 minutes (does the DLQ fill and replay cleanly?).

---

## 13. Definition of Done

- [ ] Zero double bookings under 1,000 to 10,000 concurrent users (proven by load test)
- [ ] All 14 modules implemented and demonstrable
- [ ] Every outbound call has a timeout, retry policy, and circuit breaker where appropriate
- [ ] Saga survives a crash at every step (tested)
- [ ] Idempotent booking and payment endpoints
- [ ] Integration tests run on Testcontainers in CI
- [ ] Dashboard shows queue length, hold rate, and error rate in real time
- [ ] README with architecture diagram, trade-offs, and a "what I would do differently" section
- [ ] A short write-up of each failure scenario above and how the system handled it

---

## 14. Stretch Ideas

- Dynamic pricing based on demand
- Seat recommendation ("best available together")
- Resale marketplace with ownership transfer
- Fraud scoring on booking attempts
- Multi-region deployment with active-passive failover
- Anti-bot challenge (proof-of-work or CAPTCHA) at waiting room entry

---

## 15. Learning Resources (keep it small)

- *Designing Data-Intensive Applications*, Martin Kleppmann (replication, partitioning, transactions)
- Spring Cloud Gateway, Resilience4j, and Spring Kafka official docs
- Microservices.io patterns: Saga, Outbox, CQRS
- k6 docs for load testing
