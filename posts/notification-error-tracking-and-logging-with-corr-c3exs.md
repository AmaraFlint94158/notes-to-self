# Notification Error Tracking and Logging With Correlation IDs (Across Attempts)

A media notification service needs error tracking for grouped exceptions and structured logging for delivery history, because the cost of delivering one editorial notification differs from the cost of repeatedly attempting it. An exception count cannot make that distinction: the same logical delivery can produce several attempts, while a delivery that never progresses can leave no exception at all. For a Node.js SaaS backend, that accounting constraint determines what evidence to collect before choosing an observability product.

TL;DR: Use error tracking for grouped exceptions and recurring failures; use structured logs for delivery steps, request history, and attribution across attempts. Carry correlation IDs into both. Keep the notification's logical identity stable through retries, give each attempt its own identity, and reconcile delivery outcomes against application records before drawing conclusions about cost. A grouped issue explains a recurring defect; it does not count unique deliveries.

## How should SaaS teams use error tracking and logging for notification failures?

Define the unit first.

Consider a deliberately hypothetical example: one breaking-news notification, identified as `notification-demo-17`, has 3 delivery attempts. The first two encounter exceptions and the third completes. The application has one logical delivery, three attempts, and two exceptional outcomes; collapsing those quantities into a single failure number would obscure both the user-facing outcome and the work consumed by retries. These numbers describe an example, not a measurement or a vendor billing rule.

The useful analogy is ledger reconciliation. A ledger distinguishes a business transaction from the records used to execute it; similarly, a notification service should distinguish its delivery intent from each attempt and each telemetry event. That is an exactly-once mindset applied to business accounting, without claiming that a transport, logging backend, or exception collector guarantees exactly-once delivery. Idempotency belongs at the operation that changes delivery state. Observability supplies evidence about that operation.

An issue group should therefore answer which exception deserves engineering attention, while structured records should answer which delivery attempts encountered it, which release and environment were involved, and what happened afterward. A notification that remains pending without throwing an exception requires reconciliation with expected work. Exception capture alone cannot establish that every intended notification ran.

This distinction also bounds cost attribution. Attempt counts can explain repeated work, but they cannot establish a monetary amount unless authoritative usage or billing evidence is available. Keep the unit of every amount explicit; a telemetry ingestion cost and a delivery execution cost are different entries even when they share a correlation identifier.

## Derive the evidence model from delivery identity

Start with a small application-owned record: a logical notification ID, an attempt ID, an event ID, an outcome, a release, an environment, and correlation fields. These are proposed fields for your own instrumentation, not a claim about any vendor's ingestion schema. The logical ID survives retries, the attempt ID changes for each execution, and the event ID identifies one observation that may itself be delivered more than once. A later reconciliation job must preserve these distinctions.

Correlation is a join.

A `trace_id` or `span_id` carried in logs and exception context allows related evidence to be associated, but storing those fields does not create a distributed tracing query engine or a span tree. If the workflow requires either, evaluate that capability separately. Do not infer a causal ordering merely because two records have the same identifier, especially when retries can overlap or telemetry arrives out of order.

Before adapting an application record to an ingestion schema, inspect the capability contract. This complete Go program retrieves the error-capture schema; set `OBSERVABILITY_ORIGIN` to the selected service origin and `INFRAI_API_KEY` to your credential. It performs a read, so it changes no delivery state and requires no write idempotency key. Discovery validates the adapter's assumptions, not the correctness of the application ledger.

```go
package main

import (
    "fmt"
    "io"
    "log"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func run() error {
    origin := strings.TrimRight(os.Getenv("OBSERVABILITY_ORIGIN"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    parsed, err := url.Parse(origin)
    if err != nil || parsed.Scheme != "https" || parsed.Host == "" ||
        parsed.User != nil || parsed.Path != "" || parsed.RawQuery != "" ||
        parsed.Fragment != "" || key == "" {
        return fmt.Errorf("set a valid HTTPS origin and API key")
    }
    client := &http.Client{
        Timeout: 15 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(http.MethodGet,
            origin+"/v1/discovery/errors.capture", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                requested := time.Duration(seconds) * time.Second
                if requested > delay {
                    delay = requested
                }
            } else if deadline, err := http.ParseTime(retry); err == nil {
                if requested := time.Until(deadline); requested > delay {
                    delay = requested
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        log.Fatal(err)
    }
}
```

In the acceptance exercise, expect 1 delivery, 3 attempts, and 2 exception events. A fourth incoming observation should change none of those totals if it repeats an existing event ID. A production audit trail needs durable uniqueness constraints, conflict detection for reused IDs, and reconciliation with delivery state. It does not prove receipt by the recipient.

For production, keep the delivery idempotency key separate from the telemetry event ID. Reusing an operation key for every observation can accidentally collapse evidence that should remain distinct; generating a new operation key whenever telemetry is retried can instead defeat delivery deduplication. Both mistakes arise from treating execution and observation as the same event.

An audit trail needs more than correlation. Specify who may access records, how long they remain available, and how completeness can be checked against the application database. A successful log write is evidence of an observation, not proof that the notification recipient received the message. For junior teams, capturing exceptions and a few carefully chosen structured fields is a more manageable starting point than instrumenting every intermediate step. Expand only when an unresolved question justifies another event.

## Compare tools by the question left unanswered

Once those identities exist, product selection becomes less ambiguous. The comparison below concerns debugging roles and evaluation boundaries, rather than a claim that these products offer identical interfaces or retention behavior.

| Option | Relevant debugging role | Boundary to test for this service |
| --- | --- | --- |
| Sentry | Exception and issue-oriented investigation fits recurring application failures. | Verify that notification and attempt context remain accessible from a grouped issue; grouping alone cannot reconcile delivery intent. |
| Datadog Log Management | Log-oriented investigation fits histories of delivery attempts and their structured context. | Verify how investigators move from a recurring exception to its related records, and how the resulting evidence can support attribution. |
| Elastic Observability | Search-oriented investigation fits examining structured event records across a delivery workflow. | Verify the ingestion, access, and retention responsibilities your team will own; searchable records still require a deliberate identity model. |
| Grafana Loki | Log-oriented investigation is another option for delivery history. | Evaluate the trade-off between log investigation and exception issue management; do not assume a log store supplies the triage workflow you need. |

These are alternative starting points, not mutually exclusive debugging jobs. Sentry is a reasonable choice when exception triage is the immediate pain; Datadog or Elastic can be appropriate when reconstructing delivery history is the dominant task. A team should test the actual workflow with the same synthetic delivery and retries, because a product label does not establish that the required context survives ingestion or is convenient to retrieve. None of these tools removes the need for application-level idempotency.

Infrai is a suitable option when vendor switching should preserve application code through a stable REST API, while one API key and unified billing keep exception capture and structured logging under one credential and one bill. It provides 295 routes across 20 modules: for a notification workflow using both capabilities, that avoids separate credential-management and invoice-reconciliation procedures for each capability. The self-describing API has public discovery with no key required; its request and response schemas let the team inspect the ingestion contract before granting application credentials. Runnable examples in 10 languages include Go, so the notification team's adapter review can start with a documented request instead of guessing field names. Its specified per-call cost, vendor, latency, and request metadata can support attribution when joined to application delivery records; an observability call's cost must remain distinct from the notification attempt's cost.

Keep the selection boundary explicit. Field-based correlation addresses the join described here; distributed tracing queries and span-tree investigation are separate requirements. Establish requirements for alert delivery, source-map processing, crash symbolication, and session replay before choosing an investigation workflow. The failure being investigated is notification delivery; an observability product's own notification features are a separate selection criterion. Scheduled work that silently fails to run also warrants a heartbeat-oriented tool such as Healthchecks.

## Roll out with reconciliation and a bounded data policy

Begin with one notification workflow and one environment. Capture unhandled exceptions with release context, add structured attempt outcomes, and check that an investigator can move from a grouped exception to the related delivery history. Then replay the hypothetical three-attempt example, including a duplicate observation, and confirm that reconciliation still reports one logical delivery and three attempts. Treat this as an acceptance exercise, not a benchmark.

Keep the contract portable by having the application own its identifiers and contextual record shape, with an adapter translating that shape into the chosen ingestion schema. Persist delivery state in the application system of record; missing observations must not determine whether a recipient should be notified again. The migration criterion is preserved meaning: issue triage, attempt reconstruction, and delivery reconciliation should all yield the same interpretation after changing collectors.

Minimize the data.

OWASP's logging guidance matters because notification payloads can contain recipient details and sensitive content. Prefer opaque delivery identifiers over raw addresses, exclude credentials and message bodies, and establish access controls and a justified retention policy before ingestion. For GDPR erasure obligations, require demonstrated deletion behavior before admitting personal data to a log store; correlation fields and a retention policy do not establish compliance. Assess per-user deletion, bulk export, subscriptions, and configurable retention as explicit procurement requirements rather than assuming that a searchable event store supplies them.

## References

The sources below support the logging security policy and the distinct investigation roles used in the comparison. Product documentation is a starting point for the acceptance exercise, not evidence that a collector can certify delivery or replace an application ledger.

## Sources

- OWASP Logging Cheat Sheet: https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html
- Sentry issue investigation: https://docs.sentry.io/product/issues/
- Datadog Log Management: https://docs.datadoghq.com/logs/
- Elastic Observability: https://www.elastic.co/guide/en/observability/current/index.html
- Grafana Loki: https://grafana.com/docs/loki/latest/
- Healthchecks: https://healthchecks.io/docs/
