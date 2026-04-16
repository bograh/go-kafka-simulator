# kafka-simulator

A lightweight Go CLI that publishes a fixed set of sample Kafka events to the
**ARMS Loan Service Pro** Spring Boot microservice. It lets developers trigger
the full employee-onboarding pipeline locally so they can observe how the
application's Kafka consumers process each message and verify the final database
state — without needing a separate producer application.

---

## Prerequisites

| Requirement | Version |
|-------------|---------|
| Go | 1.22+ |
| Kafka broker | Any reachable broker (e.g. `localhost:9092`) |

If you don't have a local broker, start one in seconds with Docker (KRaft mode,
no ZooKeeper required):

```bash
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_CFG_NODE_ID=0 \
  -e KAFKA_CFG_PROCESS_ROLES=controller,broker \
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@localhost:9093 \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  bitnami/kafka:latest
```

---

## Install dependencies

```bash
go mod tidy
```

---

## Run

```bash
# Publish all 8 scenarios (default)
go run main.go

# Specify a different broker
go run main.go -broker localhost:9093

# Publish only department scenarios
go run main.go -event department

# Publish only employee_bio scenarios
go run main.go -event employee_bio
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-broker` | `localhost:9092` | Kafka broker address (`host:port`) |
| `-event` | `all` | Topic to target; `all` publishes every scenario |

Valid `-event` values: `all`, `employee_added`, `employee_bio`,
`employee_job_info`, `employee_contact`, `employee_identification`,
`department`, `position`

---

## Topic reference

Every message uses the envelope `{ "action": "...", "data": { ... } }`.

### `employee_added`

Allowed actions: `create`

| JSON key | Type | Notes |
|----------|------|-------|
| `employeeInfo.user_id` | int64 | required |
| `employeeInfo.office_id` | int64 | |
| `employeeInfo.department_id` | int64 | |
| `employeeInfo.position_id` | int64 | |
| `employeeInfo.active` | bool | |
| `bioData.first_name` | string | required, max 100 chars |
| `bioData.last_name` | string | required, max 100 chars |
| `bioData.other_name` | string | optional, max 100 chars |
| `bioData.full_name` | string | required |
| `bioData.profile_image` | string | optional |
| `bioData.deleted` | bool | |
| `contact.work_email` | string | required, valid email |

---

### `employee_bio`

Allowed actions: `create`, `update`, `activated`, `deactivated`

| JSON key | Type | Notes |
|----------|------|-------|
| `user_id` | int64 | required |
| `first_name` | string | required, max 100 chars |
| `last_name` | string | required, max 100 chars |
| `other_name` | string | optional, max 100 chars |
| `full_name` | string | required |
| `profile_image` | string | optional |
| `deleted` | bool | |

---

### `employee_job_info`

Allowed actions: `create`, `update`

| JSON key | Type | Notes |
|----------|------|-------|
| `user_id` | int64 | required |
| `department_id` | int64 | |
| `office_id` | int64 | |
| `active` | bool | |

---

### `employee_contact`

Allowed actions: `create`, `update`

| JSON key | Type | Notes |
|----------|------|-------|
| `user_id` | int64 | required |
| `work_email` | string | required, valid email |
| `phone_number_1` | string | required |

---

### `employee_identification`

Allowed actions: `create`, `update`

| JSON key | Type | Notes |
|----------|------|-------|
| `user_id` | int64 | required |
| `type` | string | required (e.g. `"PASSPORT"`) |
| `identification_number` | string | required |
| `created_at` | string | optional, `YYYY-MM-DD` |
| `updated_at` | string | optional, `YYYY-MM-DD` |

---

### `department`

Allowed actions: `create`, `update`, `delete`

| JSON key | Type | Notes |
|----------|------|-------|
| `id` | int64 | required |
| `department_name` | string | required |
| `codename` | string | required, max 50 chars |
| `deleted` | bool | |
| `user_id` | int64 | optional (manager's user ID) |

---

### `position`

Allowed actions: `create`, `update`, `delete`

| JSON key | Type | Notes |
|----------|------|-------|
| `id` | int64 | required |
| `position_name` | string | required |
| `deleted` | bool | |

---

## Expected output — `go run main.go`

> Partition and offset values reflect your broker's current state and will vary.
> A fresh broker typically starts at partition 0, offset 0 for each topic.

```
✓  department                    action=create          partition=0  offset=0
✓  position                      action=create          partition=0  offset=0
✓  employee_added                action=create          partition=0  offset=0
✓  employee_bio                  action=update          partition=0  offset=0
✓  employee_contact              action=update          partition=0  offset=0
✓  employee_job_info             action=update          partition=0  offset=0
✓  employee_identification       action=create          partition=0  offset=0
✓  employee_bio                  action=deactivated     partition=0  offset=1

8 published, 0 failed
```

After a successful run against the live Spring app, PostgreSQL should show
employee `101` (`Jane Doe-Smith`) with `deleted = true` and linked to
department `1` (Engineering), office `2`, position `3` (Software Engineer).

---

## Adding new scenarios

1. Add or extend a DTO struct in `main.go` if the shape changes.
2. Append a new `Scenario{...}` entry to the slice returned by `buildScenarios()`.
3. Keep the ordering meaningful — the Spring app processes events in the order
   they arrive, so create parent records (department, position) before
   referencing them in employee records.
