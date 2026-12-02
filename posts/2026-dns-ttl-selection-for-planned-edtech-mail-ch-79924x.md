# 2026 DNS TTL Selection for Planned Edtech Mail Changes With Auditable Delivery Evidence

Choose a short DNS TTL for a bounded change window, retain a longer TTL during stable operation, and require delivery evidence before declaring an edtech mail transition complete. TL;DR: lower the TTL before changing record values, allow the previous cache lifetime to elapse, then change, observe, and reconcile. A successful admin-console write is evidence of a configuration operation; it cannot establish that a course reminder reached a learner.

This engineering decision record concerns an internal console that manages DNS records for an education platform's sending domains. Its decision axis is the evidence needed to distinguish publication, cache convergence, authentication, and delivery. The distinction matters for enrollment confirmations and assessment reminders: an operator needs an explainable transition history, while a backend needs repeatable commands whose retries do not silently create a second logical change.

## How should DNS TTL selection change before a planned mail cutover?

A TTL bounds ordinary caching of a resource record; lowering the value at the authoritative source does not rewrite copies already cached with the previous TTL. RFC 1035 defines the resource-record TTL in seconds. The operational consequence is temporal: the waiting period before a planned transition must account for the old lifetime, rather than starting a fresh clock from the newly requested short value.

Consider an illustrative policy for a course-notification domain, `courses.example`: its stable TTL is 14,400 seconds and its change-window TTL is 300 seconds. These are proposed settings, not measurements or standards requirements. If the console confirms publication of the shorter TTL at 08:00 UTC, the earliest planned record-value change under this policy is 12:00 UTC, after the four-hour previous lifetime. A 300-second TTL would mean five minutes for a newly cached answer; it does not retroactively turn a four-hour answer into a five-minute answer. For this example, an operator who lowers the TTL and immediately changes the value at 08:05 has skipped the intended pre-lowering window: a resolver that cached the old answer immediately before 08:00 can still be within its previous lifetime. The audit event should therefore retain the previous TTL as well as the requested replacement, because a later reviewer cannot reconstruct the eligibility calculation from the new value alone.

Keep those clocks separate.

That waiting rule is a lower-bound scheduling rule, conditional on the publication evidence being complete. The console should retain observations from the authoritative servers it manages; if they disagree, a single successful observation is insufficient to establish the start of the interval. Neither the interval nor a subsequent resolver sample promises universal convergence, and negative answers require their own treatment under RFC 2308. Creating a previously absent record is therefore a different operation from replacing an existing record, even when both display the same TTL field.

For mail, an additional boundary appears after DNS. DMARC evaluates authentication and identifier alignment, with policy discovery and reporting specified in RFC 7489. A passing authentication result can support an explanation of a message's identity, but it does not establish inbox placement, learner readership, or receipt by every intended recipient. Aggregate reports are also unsuitable as an immediate synchronous acknowledgment of a DNS write.

## Decision and invariants for the administrative ledger

Adopt a staged transition whose durable states distinguish requested changes, confirmed publication, eligibility to switch values, and evidence review. The console may display an eligible transition without labeling it delivered. This adds state and operator work, but it preserves the difference between what the system requested and what an observer actually saw.

The core invariant is that a record-value switch cannot occur before the old TTL interval has elapsed from confirmed publication of the lower TTL. A second invariant binds each command to a tenant, zone, record identity, desired value, and expected revision; an idempotency key reused with different intent must fail validation. A third requires each accepted transition to append an audit event whose evidence can be traced back to the particular revision being reviewed. These are application requirements, not properties automatically supplied by DNS.

The ledger analogy is useful here because retries should preserve one logical transition even when remote operations and local acknowledgments fail at different moments. It is an exactly-once mindset applied through durable intent and reconciliation, rather than an assertion that a DNS update and a local database commit share an atomic transaction. Persist the desired operation first. After an uncertain remote outcome, read back the record and reconcile before issuing another mutation.

The relevant failure boundaries are separate: an admin request may be accepted before publication; publication may precede cache expiration; successful authentication may precede delivery evidence. If a worker crashes after the remote write, its successor must recover the same operation and inspect the remote state. If another administrator changes the record, the worker must stop on the revision conflict instead of using a stale snapshot to undo that person's work.

| Policy option | Evidence it supports | Trade-off and appropriate scope |
| --- | --- | --- |
| Staged TTL reduction followed by a value switch | A reviewable publication timestamp and an explicit old-TTL waiting interval | More transition state; suitable for scheduled changes to established sending domains |
| Permanently short TTL | Short lifetimes for newly cached positive answers | Less scheduling work, with more frequent cache refresh opportunities; still needs delivery review |
| Stable long TTL with an immediate value switch | A simple mutation history | Old answers may remain usable for the previous lifetime; suitable where that overlap is acceptable |

No row proves delivery.

The selected policy favors a defensible timeline over the convenience of one button that claims the entire transition has completed. The trade-off is deliberate: stable operation favors fewer refreshes, whereas the short change window favors faster expiry of newly cached answers. Neither choice creates stability in the underlying mail system.

## The critical path is an eligibility check

The following Go example isolates the scheduling invariant for `courses.example`. It assumes that a reconciler has already confirmed publication of the lower TTL and has stored that observation with the transition; it performs no network calls and makes no claim to implement a DNS provider interface. Keeping this boundary small makes the most consequential timing rule independently reviewable.

```go
package transition

import (
    "errors"
    "fmt"
    "time"
)

type Plan struct {
    Zone          string
    OperationID   string
    Revision      uint64
    PreviousTTL   uint32
    WindowTTL     uint32
    PublishedAt   time.Time
}

func (p Plan) EligibleAt() (time.Time, error) {
    if p.Zone == "" || p.OperationID == "" {
        return time.Time{}, errors.New("missing transition identity")
    }
    if p.PublishedAt.IsZero() {
        return time.Time{}, errors.New("publication evidence required")
    }
    if p.WindowTTL == 0 || p.WindowTTL >= p.PreviousTTL {
        return time.Time{}, errors.New("expected a positive, reduced TTL")
    }
    wait := time.Duration(p.PreviousTTL) * time.Second
    return p.PublishedAt.Add(wait), nil
}

func (p Plan) CheckSwitch(now time.Time, revision uint64) error {
    if revision != p.Revision {
        return errors.New("record revision changed; reconcile intent")
    }
    eligibleAt, err := p.EligibleAt()
    if err != nil {
        return err
    }
    if now.Before(eligibleAt) {
        return fmt.Errorf("wait until %s", eligibleAt.UTC().Format(time.RFC3339))
    }
    return nil
}
```

The caller must supply a trusted clock and validate the revision atomically with its local state transition. A revision check followed by an unrelated write would leave a race. DNS-side concurrency needs its own protection or reconciliation because the local revision cannot prevent an external actor from changing a zone.

This helper deliberately rejects zero TTL and plans that do not reduce the TTL; those are scope restrictions of this particular transition workflow, rather than a statement that DNS forbids zero.

For the example settings, test the eligibility boundary at one second before the four-hour interval, exactly at the boundary, and after it. Test missing publication evidence and a changed revision as separate failures. Integration checks should cover a timeout after a successful remote mutation, duplicate operation delivery, disagreeing authoritative observations, and a previously absent record with a cached negative answer. The last case belongs to a separate negative-caching policy; this positive-record helper must not silently approve it.

A deployment should introduce the evidence fields and read-only eligibility display before allowing workers to enforce transitions. That sequence gives operators a chance to inspect computed times against existing records. It is a proposed rollout method, not a claim about an existing deployment.

## Delivery evidence controls completion and rollback

After the value switch, retain distinct observations for authoritative publication, selected recursive answers, controlled test-message authentication, and downstream delivery events where available. Attach timestamps, observer identity, the record revision, and the message identifiers needed for correlation. A DNS observation belongs to a record; a mail event belongs to a message. Joining the two requires a documented correlation rule, especially when old and new configurations overlap.

A practical console can show publication confirmed while delivery review remains pending. For controlled enrollment-confirmation messages, inspect the relevant authentication results and correlate available delivery events without converting one successful sample into a population-wide claim.

Absence of a report is incomplete evidence.

It should not become an invented success or a fabricated failure.

Rollback has a cache boundary too. Restoring a previous value cannot instantly retract the value already cached elsewhere, so preserve the previous configuration, record the reversal as a new operation, and continue observing both possible paths during the overlap. Restoration should respect the same revision controls and idempotency rules as the forward change; a rollback button must not bypass the audit trail merely because the operator is under time pressure.

For compliance, RFC 7489 specifies a mail-authentication protocol, not a certification of an organization's education-data handling or financial-control obligations. Audit trails help explain actions, but they do not establish legal compliance by themselves.

Keep unnecessary learner content out of the DNS transition ledger. Apply the organization's access, retention, and privacy requirements to message metadata and reporting data.

The resource trade-off is operational as much as technical: shorter lifetimes can produce more refresh work, while staged changes require workers, evidence storage, and review time. Budget for those activities without making unit pricing the decision rule. Completion should depend on the evidence the organization requires for its mail workflow, with the limits of each observation visible.

## Rejected option and its valid use case

This decision rejects permanently short TTLs as the default substitute for transition planning. They simplify scheduling and can be appropriate for records expected to change frequently, provided the authoritative service and operational process accommodate the refresh behavior; they still do not prove mail delivery or solve duplicate administrative writes.

For scheduled changes to established education sending domains, retain a longer stable TTL, reduce it early using the previous lifetime as the waiting bound, and restore the stable policy after evidence review. The durable result is a reconciled transition whose intent, publication, timing, and mail observations can each be explained independently.

## References

- RFC 1035, resource-record TTL field and DNS protocol definitions: https://datatracker.ietf.org/doc/html/rfc1035
- RFC 2308, negative caching and negative-answer TTL handling: https://datatracker.ietf.org/doc/html/rfc2308
- RFC 7489, DMARC policy discovery, identifier alignment, reporting, and privacy considerations: https://datatracker.ietf.org/doc/html/rfc7489
