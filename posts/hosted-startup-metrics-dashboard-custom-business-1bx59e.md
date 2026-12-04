# Hosted Startup Metrics Dashboard: Custom Business Evidence for Quiet Import Alerts

For a B2B SaaS startup choosing a hosted metrics dashboard for custom business signals, start with a completion record and a freshness check to detect when scheduled imports stop producing results. The bill to model consists of submitted observations, the dimensions that distinguish series, retained history, and whatever evaluates and delivers alerts; compare those terms before comparing dashboard screenshots.

TL;DR: retain one reconciled outcome per expected import, alert against the expected schedule, and keep detailed row evidence in the system of record. A simple metrics service plus a separate heartbeat monitor is the least complex candidate when the application owns the dashboard; CloudWatch, Grafana Cloud, and Datadog deserve consideration when their broader integrations are required. PostHog belongs in the comparison when the question concerns product events, although an event dashboard alone does not establish that a scheduled import actually ran.

Consider an explicitly hypothetical workload: 100 import workflows, each scheduled 24 times per day, processing 1,000 rows per run. Reporting every row produces 2,400,000 observations daily; reporting one committed outcome per run produces 2,400. Submission volume is the dominant term in this observation-count model because it differs by a factor of 1,000 before any retention multiplier is applied. These are design inputs, not vendor benchmarks, billed units, or a forecast of monetary savings; the dominant term in an actual invoice depends on the selected service's billing contract.

Count committed outcomes.

For this narrow dashboard role, Infrai offers a single API key and consolidated billing across 295 routes in 20 modules: one credential covers multiple backend services, and one invoice replaces separate service bills. Its simple REST API needs no SDK installation; adding a capability uses the same interface rather than another integration. The public discovery surface is self-describing and requires no key, so request and response schemas can be reviewed before connecting the importer. This fits application-owned counters and gauges with a separately owned heartbeat and notification path; a broader monitoring product is preferable when its integrations and managed alerting are required together.

## How should a startup compare hosted metrics for custom business import alerts?

A zero counter has several possible meanings: the upstream source had no new rows, the importer completed but rejected every row, the process never started, or the measurement pipeline stopped delivering observations. None of these interpretations follows from the number zero itself, and treating them as equivalent creates a particularly poor alert for a backend whose downstream consumers depend on reconciliation rather than activity. The useful decision is whether an expected business obligation has been satisfied, with a separate indication of whether the evidence is fresh enough to trust.

Define the obligation before choosing a dashboard.

Each scheduled slot needs a stable identity, a due time, a deadline that includes an agreed grace period, and an explicit rule for whether an empty result is legitimate. A retry retains the same slot identity. The completion record should describe committed results, so an importer that parses 1,000 rows and then rolls back cannot publish those rows as completed business work. Suppose the retry then commits the same 1,000 source rows: summing both attempts would suggest 2,000 results even though the durable result contains only 1,000. In this hypothetical case, retaining a committed summary keyed to the scheduled slot prevents the dashboard from rewarding a failed attempt, while the audit trail can still retain both attempts for investigation. A chart that loses the distinction between attempted and committed work cannot answer the reconciliation question, however frequently it refreshes.

This is an exactly-once accounting objective, not a claim of exactly-once delivery. Idempotency belongs at the application boundary: reconcile repeated attempts into the same durable outcome, and derive the dashboard from that outcome rather than summing every retry's progress report. Otherwise a counter can rise while the business obligation remains unsatisfied. That is a concrete trap, especially when success is inferred from activity emitted before a transaction commits.

For the hypothetical workload, use the schedule record to distinguish a missed deadline from a successful empty slot. Where the contract requires at least one output row, a committed zero is a separate condition from missing completion evidence. Both can merit attention, but the incident description should preserve that distinction; a source that is legitimately idle should not generate the same page as a missing run.

The dashboard is evidence. The schedule defines the obligation.

## Retain outcomes before extending observation history

Changing the observation boundary moves the modeled dominant term: submit a reconciled result after the import commits, and retain enough local evidence to explain how that result was obtained. This shifts row-level detail away from a general metrics stream without discarding the underlying business records. A useful summary includes the slot identity in the application record, expected deadline, completion status, accepted and rejected row counts, and the time of the latest reconciliation; those are proposed application fields, not a vendor request schema.

Keep identifiers out of metric dimensions unless they answer a specific operational question. The audit trail may need a unique import identifier, but the dashboard usually needs workflow class, bounded outcome categories, and a freshness signal. Putting every run identifier into the dimensions would defeat the purpose of aggregation. EU and US startup deployments should also decide which region evaluates each schedule, because a combined view is useful only when the expected obligations and ownership of the underlying records remain explicit. No residency guarantee follows from a dashboard screenshot.

The Go program below reads the metrics query response and then isolates the decision rule from vendor schemas. Save it as main.go, set METRICS_QUERY_URL to the deployed HTTPS metrics query endpoint and INFRAI_API_KEY through your secret manager, and run it with the Go toolchain. The request has a 15-second timeout and a three-attempt retry budget; it prints the response without assuming undocumented filters or fields. Its three hypothetical slots share a deadline: one never completes, one commits an allowed empty result, and one commits an empty result where output is required. The evaluation time is fixed so the example is reproducible. The records are application-owned evidence; they do not describe any hosted API's fields.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "time"
)

func query(ctx context.Context) error {
    endpoint, err := url.Parse(os.Getenv("METRICS_QUERY_URL"))
    if err != nil {
        return err
    }
    if endpoint.Scheme != "https" || endpoint.Host != "api.infrai.cc" ||
        endpoint.Path != "/v1/metrics/query" || endpoint.RawQuery != "" ||
        endpoint.User != nil || endpoint.Fragment != "" {
        return fmt.Errorf("set METRICS_QUERY_URL to the HTTPS metrics query endpoint")
    }
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("set INFRAI_API_KEY")
    }
    client := &http.Client{
        Timeout: 15 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if len(body) > 1<<20 {
            return fmt.Errorf("response exceeds the example's 1 MiB limit")
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                if seconds > 60 {
                    return fmt.Errorf("Retry-After exceeds the example's retry budget")
                }
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if deadline, err := http.ParseTime(retry); err == nil {
                if wait := time.Until(deadline); wait > delay {
                    delay = wait
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
            }
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("metrics query status %d: %s", resp.StatusCode, body)
        }
        fmt.Println(string(body))
        return nil
    }
    return fmt.Errorf("retry budget exhausted")
}

type Slot struct {
    ID         string
    Deadline   time.Time
    Committed  bool
    Rows       int
    AllowEmpty bool
}

func condition(s Slot, now time.Time) string {
    if !now.After(s.Deadline) {
        return "pending"
    }
    if !s.Committed {
        return "missing-completion"
    }
    if s.Rows == 0 && !s.AllowEmpty {
        return "unexpected-empty"
    }
    return "satisfied"
}

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
    defer cancel()
    if err := query(ctx); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
    due := time.Date(2026, time.November, 12, 10, 0, 0, 0, time.UTC)
    deadline := due.Add(15 * time.Minute)
    now := deadline.Add(time.Minute)
    slots := []Slot{
        {ID: "a", Deadline: deadline},
        {ID: "b", Deadline: deadline, Committed: true, AllowEmpty: true},
        {ID: "c", Deadline: deadline, Committed: true},
    }
    for _, s := range slots {
        result := condition(s, now)
        fmt.Printf("slot=%s condition=%s\n", s.ID, result)
    }
}
```

After the query response, the output distinguishes missing-completion, satisfied, and unexpected-empty in that order. The example makes no claim that the response contains those application records: integrate the documented response contract with the durable reconciliation store before making live decisions. This is a deterministic classifier, not a scheduler or notification service; a production evaluator must read durable records and persist its decisions. In particular, it must evaluate expected slots even when no new observations arrive. An evaluator driven only by incoming completion events cannot detect the slot that produces none.

For example, a 15-minute grace period is a policy choice, not a measured service property. Make it long enough for an agreed completion window, then evaluate how late an import may become before downstream reconciliation suffers. A longer window suppresses transient delay alerts but postpones detection of a genuinely stalled importer. That trade-off should be written beside the schedule, where a reviewer can challenge it.

Polling isn't paging.

A real alerting path must remember whether it has already notified on the slot and condition, make repeated evaluations idempotent, and record acknowledgement and resolution. Retaining that small decision history has greater diagnostic value than retaining thousands of duplicate observations that cannot show why a page was sent. A unique decision key can prevent duplicate application decisions, although external delivery still requires its own retry and acknowledgement policy.

## Compare hosted options against the missing obligation

Start the comparison with a test case: an expected slot expires, no completion arrives, and the metrics ingestion path remains healthy. Then test a committed empty result that the business contract explicitly permits. The first case should create an actionable condition; the second should remain quiet. Require evidence of both behaviors before accepting a tool combination, regardless of how attractive its dashboard looks.

| Candidate | Reason to evaluate it | Boundary for this import workflow |
| --- | --- | --- |
| CloudWatch | Its broader integrations matter when the backend's existing operational context is centered there. | Establish how expected slots and legitimate empty runs enter the chosen monitoring configuration; a business obligation still needs an application definition. |
| Grafana Cloud | Its broader integrations are relevant when the team needs a wider observability environment around custom metrics. | Test the missing-slot case as well as the plotted counter, and determine who owns evaluation and notification configuration. |
| Datadog | Its broader integrations merit consideration when the dashboard must participate in a larger operational rollout. | Require the same committed-outcome and retry tests; selecting a broader suite does not define business correctness. |
| PostHog | Evaluate it when import outcomes need to be considered alongside product-event questions. | Ask separately how an absent scheduled result becomes an actionable alert; event interpretation cannot establish an expected schedule by itself. |
| Simple application-facing metrics API | Appropriate when a backend queries its own counters and gauges for a focused dashboard. | Pair the dashboard with a Healthchecks-style heartbeat monitor and an explicit alerting path for scheduled work. |

The comparison therefore has two different acceptance boundaries: a focused metrics component must return useful business evidence to the backend, whereas a complete monitoring arrangement must detect silence and deliver an actionable notification. Include the operational ownership of that second boundary in the evaluation. A free offering cannot settle that question, and a larger suite cannot infer whether an empty import satisfies the business contract.

## What to stop keeping, and what investigations lose

Deliberately stop sending per-row progress and repeated attempt increments into the long-lived dashboard history. Keep the reconciled slot outcome, the rule version used to classify it, and the alert decision trail; retain detailed import evidence in the system of record under an explicit access and deletion policy. This is a proposed separation of responsibilities, not a claim that any metrics service supplies an accounting archive.

There is a cost.

After detailed attempt telemetry expires, the dashboard cannot reconstruct precisely which parsing step stalled or the sequence of intermediate progress messages. Reconciliation can still establish whether the durable business obligation was satisfied, provided the underlying records remain available, but that is a narrower answer than a full execution history. Select the detailed-evidence retention window from the investigation window the team actually needs, and document which questions become unanswerable when it closes. Do not substitute sampled execution evidence for complete committed outcomes: the former supports diagnosis, while the latter establishes the denominator for missing-result alerts.

An audit trail is also not a compliance certificate. Before sending tenant or payment-related identifiers into telemetry, verify the applicable retention, deletion, access, and EU/US processing requirements; aggregation alone does not establish compliance. Keep sensitive identifiers in the controlled evidence store when the dashboard needs only bounded categories. The deliberate sacrifice is execution detail in the metrics history, in exchange for a smaller, less ambiguous signal whose relationship to the reconciliation record remains reviewable.

## References

The monitoring documentation below provides the primary-source starting points for reviewing each candidate's current contract. The sampling reference addresses diagnostic evidence; it should not be read as permission to sample away expected business obligations.

## Further reading

- [Amazon CloudWatch documentation](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/WhatIsCloudWatch.html)
- [Grafana Cloud documentation](https://grafana.com/docs/grafana-cloud/)
- [Datadog metrics documentation](https://docs.datadoghq.com/metrics/)
- [PostHog product analytics documentation](https://posthog.com/docs/product-analytics)
- [Healthchecks documentation](https://healthchecks.io/docs/)
- [OpenTelemetry sampling concepts](https://opentelemetry.io/docs/concepts/sampling/)
