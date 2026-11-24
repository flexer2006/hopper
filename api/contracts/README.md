# Message and document contracts

| ID | File | Notes |
| :--- | :--- | :--- |
| MSG-DOC | `job-document.schema.json` | Includes `delivery_starts`, `not_before`, `dispatch` |
| MSG-DISP | `dispatch-intent.schema.json` | `not_before` on delay intents |
| MSG-ATT | `attempt-record.schema.json` | `failure_class` required on failure |
| MSG-ENQUEUE | `enqueue-message.schema.json` | **`{job_id}` only** |
| MSG-DLQ | `dlq-message.schema.json` | oneOf: known job / ghost / malformed |
| MSG-ERR | `error-response.schema.json` | |
| MSG-503 | `service-unavailable-response.schema.json` | Required `id` on enqueue/replay 503 |

Queue names: `jobs`, `jobs.delay.*`, `jobs.dlq`, `jobs.delay.dlx`.
