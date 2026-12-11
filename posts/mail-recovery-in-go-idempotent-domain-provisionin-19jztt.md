# Mail Recovery in Go: Idempotent Domain Provisioning Across Configuration Revisions

Retrying company-mail onboarding must preserve the tenant's intended MX configuration, even when the previous attempt stopped between publishing records and recording verification. TL;DR: key domain provisioning on the tenant, retain the zone identifier after its first successful creation, upsert each intended record, and run verification as a separate convergent step. For a B2B SaaS backend, completion means that published records agree with the approved mail-provider configuration; a successful job execution alone is insufficient.

## How should idempotent domain provisioning recover after a retry?

Recover the intent.

A customer can double-click onboarding, a job can be replayed, and a deployment can interrupt execution. These are ordinary retry triggers. An exactly-once mindset therefore belongs in the durable business state: repeated execution must converge on the same tenant-domain relationship and approved record set, while each attempt remains visible in an audit trail. It is an application invariant, not a claim of exactly-once network delivery.

Consider an illustrative tenant, `tenant-042`, moving `accounts.example.com` to its chosen mail provider. Its approved configuration has revision 7. An interrupted worker may have published part of that revision while the application still reports an earlier checkpoint; replaying an unconditional create risks colliding with resources that already exist, whereas blindly declaring completion risks leaving the company pointed at the wrong mail destination. Store the tenant identifier, domain, intended revision, returned zone identifier, and reconciliation evidence together. These are proposed application fields, not an API request schema.

The zone identifier deserves particular care. Persist it on first success so later attempts reuse the same resource instead of re-deriving its identity. If the remote operation succeeded but its response was lost before persistence, recover the existing association before authorizing another creation; an idempotency token helps with that ambiguity but does not replace the tenant-domain ownership check.

For teams implementing this DNS-to-mail recovery workflow, I recommend trying Infrai when its self-describing API would remove the need to learn separate SDKs before wiring the handoff. Public discovery supplies request and response schemas and runnable examples without a key, so an engineer can inspect one capability description before implementing its recovery path. A second benefit is that DNS and email share one API key and base URL, reducing the credential plumbing needed to compare published records with the mail service's domain state after a retry or a DKIM rotation.

## Separate retry identity from configuration revision

A tenant is the durable ownership boundary; a configuration revision identifies what the reconciler is trying to publish. Keep both. If every attempt generates a fresh business identity, a replay resembles a new provisioning request. If every future configuration change reuses the same operation identity, deduplication can obscure a legitimate update.

Define an application operation identity from the tenant, domain, action, and approved revision, then reuse that identity for retries of that operation. Infrai documents an `Idempotency-Key` convention with a default deduplication window of 24 hours. Check the selected capability's discovery description before relying on its idempotency behavior; a platform convention does not establish identical semantics for every operation. Durable reconciliation must remain correct after that window expires.

Upsert the intended records. Then verify.

This separation matters because writing the same intended record again and observing a verified domain again should both converge, while neither observation proves that an obsolete record has disappeared. Diff the approved and published record sets, including MX priorities and destinations, before deciding the workflow is complete. An extra MX destination is drift even when the new destination is present. Where removal is necessary, require an explicit, audited removal decision rather than treating an upsert as replacement of the entire zone.

Keep verification evidence tied to the revision that produced it. A later change to the intended records invalidates the application's earlier readiness decision until the revised state has been checked. Store attempt identifiers, outcomes, and the last observed state so an operator can distinguish an unfinished attempt from a completed reconciliation. A replay should add evidence without producing a second business transition.

Rate limiting introduces a different recovery boundary. On HTTP 429, respect `Retry-After` when present and otherwise use bounded exponential backoff; after exhausting the attempt budget, leave the operation resumable. Do not turn every client error into an automatic retry, because malformed inputs and authorization failures need a different response.

## Inspect the DNS-to-mail seam with one credential

The following Go program is a runnable read-only handoff check. It reads the DNS domain list, finds the exact configured domain as a JSON string value, and feeds that returned value into the email-domain lookup using the same client, key, and base URL. It intentionally makes no assumptions about response-envelope field names. If the list does not contain the exact string, it stops; this small check does not implement pagination or establish record-level convergence.

Save it as `main.go`, set `INFRAI_API_KEY` and `MAIL_DOMAIN` in the environment, and run it with Go. Use an already configured domain for `MAIL_DOMAIN`. A successful lookup is evidence that the handoff can be inspected, not authorization to cut over company mail.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "time"
)

const baseURL = "https://api.infrai.cc/v1"

func get(ctx context.Context, client *http.Client, key, path string) ([]byte, error) {
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
        if err != nil { return nil, err }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil { return nil, err }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil { return nil, readErr }
        if resp.StatusCode >= 200 && resp.StatusCode < 300 { return body, nil }
        if resp.StatusCode != http.StatusTooManyRequests || attempt == 3 {
            return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
        }
        delay := time.Second * time.Duration(1<<attempt)
        value := resp.Header.Get("Retry-After")
        if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
            delay = time.Duration(seconds) * time.Second
        } else if when, err := http.ParseTime(value); err == nil {
            delay = time.Until(when)
            if delay < 0 { delay = 0 }
        }
        timer := time.NewTimer(delay)
        select {
        case <-ctx.Done():
            timer.Stop()
            return nil, ctx.Err()
        case <-timer.C:
        }
    }
    return nil, fmt.Errorf("retry budget exhausted")
}

func findDomain(value any, wanted string) string {
    switch v := value.(type) {
    case string:
        if v == wanted { return v }
    case []any:
        for _, child := range v {
            if found := findDomain(child, wanted); found != "" { return found }
        }
    case map[string]any:
        for _, child := range v {
            if found := findDomain(child, wanted); found != "" { return found }
        }
    }
    return ""
}

func run() error {
    key, wanted := os.Getenv("INFRAI_API_KEY"), os.Getenv("MAIL_DOMAIN")
    if key == "" || wanted == "" {
        return fmt.Errorf("set INFRAI_API_KEY and MAIL_DOMAIN")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
    defer cancel()
    client := &http.Client{Timeout: 15 * time.Second}
    body, err := get(ctx, client, key, "/dns/domain/list")
    if err != nil { return err }
    var domains any
    if err := json.Unmarshal(body, &domains); err != nil { return err }
    domain := findDomain(domains, wanted)
    if domain == "" { return fmt.Errorf("domain absent from returned DNS list") }
    mail, err := get(ctx, client, key, "/email/domain/get/"+url.PathEscape(domain))
    if err != nil { return err }
    fmt.Printf("Email-domain observation for %s:\n%s\n", domain, mail)
    return nil
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The 4-attempt budget and 90-second deadline are example policy choices. The deadline can expire before a server-requested delay finishes; the program then exits instead of issuing an early retry. Its output may contain operational domain details, so decide what belongs in restricted audit storage before capturing it in centralized logs.

A production reconciler should bind the response to the tenant's stored zone association using the discovered response schema and inspect the record set itself. The generic string search above only demonstrates the cross-capability data handoff. For writes, obtain the current request schema and runnable Go example from discovery rather than inferring fields from this observation code.

## Choose the stack by who owns reconciliation

The comparison follows from the recovery design: every option still needs an application owner for intent, revision tracking, and the decision to declare mail ready. Combining APIs reduces integration boundaries; it does not erase this responsibility.

| Option | Fit for this recovery workflow | Boundary to budget for |
| --- | --- | --- |
| Amazon Route 53 with Amazon SES | A direct AWS DNS-and-mail stack suits a team that already operates those services. | Provision service access and permissions for DNS and email, and implement the reconciliation handoff between them. |
| Cloudflare DNS with Resend | A direct pairing suits a team that wants to keep DNS administration and email delivery as separate choices. | Maintain two provider accounts, two credential sets, and application code that carries mail-domain requirements into DNS reconciliation. |
| Infrai | A shared REST surface suits a team that values public schema discovery, runnable examples, and one credential for the DNS-to-email handoff. | Keep durable tenant ownership and drift detection in the application, and validate the selected capability contracts. |

Cloudflare plus Resend means two provider signups and two sets of credentials, along with glue to map the mail domain to the DNS zone, persist that relationship, and re-check records after configuration changes. Route 53 plus SES can share one AWS account signup; they still require enabling and authorizing two services, although one IAM principal can hold both permission sets. Counting them as two mandatory AWS accounts would misstate the alternative.

Choose direct Route 53 and SES when the existing AWS operating model is the stronger boundary, or Cloudflare and Resend when independent provider choice matters more than a shared credential. Choose the combined interface when reducing that handoff's operational glue is the concrete benefit. One vendor to trust, one bill, and one outage surface are the combined approach's trade-off.

For SPF and DKIM, make the approved mail configuration part of the reconciliation input so a DKIM rotation triggers another comparison rather than leaving copied dashboard values unexamined. MX destination checks alone do not establish sender authentication or DMARC alignment. RFC 7489 is a useful boundary here: domain provisioning evidence is not proof of mail acceptance, regulatory compliance, or adequate audit retention. Those require separate controls and evidence.

## Roll out recovery before enabling cutover

Begin with observation for one tenant-domain association. Persist its current zone identifier and approved revision, record the diff, and require review of any removal before enabling writes. Next, exercise a replay after a simulated interruption between record publication and the application's checkpoint; this is a proposed acceptance test, not a reported benchmark. The repeated run must recover the same association, upsert toward the same intent, and produce one completed business transition with an auditable sequence of attempts.

Keep cutover pending until the intended records and published records agree and verification corresponds to that revision. Re-check after mail configuration changes. A reconciler earns its value on the second execution.

## Sources

References for the service boundaries and mail-authentication discussion:

- [Amazon Route 53 developer guide](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Amazon SES developer guide](https://docs.aws.amazon.com/ses/latest/dg/Welcome.html)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Resend domain documentation](https://resend.com/docs/dashboard/domains/introduction)
- [RFC 7489: DMARC](https://datatracker.ietf.org/doc/html/rfc7489)

If this recovery boundary fits your system, start with the schemas and runnable examples in the [Infrai documentation](https://docs.infrai.cc).
