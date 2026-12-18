# DNS Change Auditing: Evidence Custody Before School Domain Onboarding Completes

Complete school-domain onboarding only after a durable audit record links the approved DNS change to an identified actor, and a separate verification establishes the domain-control evidence required by the onboarding policy. Keep mail-authentication observations alongside that decision, with their own scope and collection time. These are different claims.

TL;DR: Put the authoritative record of who requested and executed each DNS change in a protected audit store under an explicit retention policy; use searchable operational logs to locate that record. Keep the onboarding decision and its evidence references in the application ledger. A DNS observation or a mail-authentication report cannot supply the missing human attribution.

This decision concerns an edtech service admitting a school domain before sending enrollment invitations. Its selection axis is deliverability evidence: can a reviewer explain which mail-authentication conditions were observed, which ownership check passed, and why onboarding was permitted? The objective is accountable admission, not a claim that a passing check guarantees inbox delivery.

## What does the evidence actually prove?

DMARC supplies a useful boundary for this design. RFC 7489 describes domain alignment involving SPF and DKIM, domain-owner policy, and reporting about message authentication. Its aggregate-report format includes a reporting interval, evaluated policy, authentication results, and message counts. Those fields help explain mail-authentication observations; they do not constitute a history of who edited the underlying DNS records. The specification also gives receivers discretion in handling messages, which limits what an onboarding service can infer about delivery from published policy alone.

Keep that distinction explicit.

For the proposed school onboarding workflow, define three evidence classes: an attributed change request, a domain-control verification result, and mail-authentication observations. The first answers who authorized the intended state. The second records whether the school's domain satisfied the service's chosen control test. The third supports a narrower assessment of authentication conditions for school mail. Store the verification method with its result, because a bare Boolean named `verified` cannot tell a later reviewer which claim was tested.

A concrete review example is a pending enrollment domain, `school.example`, whose onboarding record refers to request `onboard-42`. These identifiers are illustrative, not an incident report. The relevant question is whether that record points to a particular successful verification and the corresponding mail evidence, rather than merely sharing a domain string with whichever observation happens to be newest. Reusing a domain name across unrelated attempts must not silently transfer an earlier approval.

## Where should the DNS change auditing record live?

Adopt a retained audit store as the authority for attributable change events, with search as a derived access path and the application ledger as the authority for the onboarding decision. This is a proposed custody design, not a storage requirement imposed by DMARC. Assign each store an owner, recovery procedure, and access policy before treating its contents as evidence.

The main invariant is that a completed onboarding decision references durable evidence for the same tenant, domain, and attempt. A second invariant is that retrying the same request cannot append a second logical completion. The audit record should preserve the authenticated principal, any delegated executor, the authorization reference, intended before-and-after state, and the outcome; a later correction should be another attributable event. Keeping both requester and executor matters when automation performs an approved change.

Preserve uncertainty as state.

A request to change DNS, acknowledgment by the change executor, an observation of the resulting record, and an onboarding approval should be separate events in this design. None substitutes for all the others. If an external change succeeds but the acknowledgment is lost, record the attempt as unresolved and reconcile it against subsequent evidence; do not relabel it as a confirmed failure merely because the application timed out. Conversely, successful observation alone does not identify the person responsible for the observed value.

This is the exactly-once mindset applied to a business transition: one durable completion per onboarding attempt, with reconciliation for external effects. It does not claim exactly-once execution across independent systems. A correlation identifier makes related events discoverable; a transaction and a uniqueness constraint enforce the local completion rule.

Compliance introduces another boundary. RFC 7489 discusses privacy considerations around reporting, including information disclosed through reports. Retention duration, deletion obligations, jurisdiction, and acceptable employee attribution require the organization's own policy and legal review; the RFC does not supply a universal audit-retention period or certify this architecture. Avoid copying message content into the change ledger merely to make a review screen more convenient.

## Compare custody by the question it can answer

The following table compares roles in this proposed design. It is a decision aid, not a claim about the guarantees of every implementation in a category. Evaluate actual access controls and retention behavior before assigning a store one of these roles.

| Candidate authority | Evidence it can hold | Boundary for school onboarding | Chosen role |
| --- | --- | --- | --- |
| Searchable operational logs | Execution details, errors, correlation identifiers | A missing search result needs investigation before it can support a completeness claim | Incident investigation and evidence discovery |
| Retained audit store | Attributed requests, outcomes, evidence references | Protection and retention depend on configured controls and administration | Authority for change accountability |
| Application ledger | Attempt state and the evidence used for admission | A status field alone cannot reconstruct the underlying evidence | Authority for the onboarding decision |
| Mail-authentication reports | Reported authentication outcomes within a reporting interval | They do not identify the DNS editor or establish a universal delivery guarantee | Supporting deliverability evidence |

Select on the ability to reconstruct a decision. A reviewer should be able to start from one completed onboarding attempt, retrieve its attributed change history and verification result, and inspect the scope of its mail evidence without guessing which records belong together. Search speed is useful, but it is downstream of that requirement.

The operational trade-off is additional custody work: protected retention, access reviews, evidence retrieval, and recovery all consume engineering effort and storage. Bound that effort by keeping a small application ledger and retaining larger supporting artifacts according to their own policies. No particular retention duration follows from this comparison.

## Commit the decision with its audit event

The critical path below deliberately starts after external verification. It illustrates a local commit boundary, not a DNS client or a DMARC implementation. The evidence reference identifies an already durable bundle that includes the control-check result and the mail observations used by the admission policy; the authenticated request context supplies the principal.

```go
package onboarding

import (
    "context"
    "errors"
)

var ErrConflict = errors.New("request identity reused with different evidence")

type Completion struct {
    TenantID    string
    Domain      string
    AttemptID   string
    RequestKey  string
    PrincipalID string
    EvidenceRef string
    PolicyRef   string
}

type Tx interface {
    // LockAttempt serializes completion for this tenant and attempt.
    LockAttempt(context.Context, string, string) error
    Completed(context.Context, string, string) (Completion, bool, error)
    // CheckEligibility validates domain binding and the retained evidence.
    CheckEligibility(context.Context, Completion) error
    AppendAudit(context.Context, Completion) error
    SaveCompletion(context.Context, Completion) error
}

type Store interface {
    // InTx commits all writes together or rolls them all back.
    InTx(context.Context, func(Tx) error) error
}

func Complete(ctx context.Context, db Store, c Completion) error {
    if c.TenantID == "" || c.Domain == "" || c.AttemptID == "" ||
        c.RequestKey == "" || c.PrincipalID == "" ||
        c.EvidenceRef == "" || c.PolicyRef == "" {
        return errors.New("missing completion identity or evidence")
    }
    return db.InTx(ctx, func(tx Tx) error {
        if err := tx.LockAttempt(ctx, c.TenantID, c.AttemptID); err != nil {
            return err
        }
        old, exists, err := tx.Completed(ctx, c.TenantID, c.AttemptID)
        if err != nil {
            return err
        }
        if exists {
            if old != c {
                return ErrConflict
            }
            return nil
        }
        if err := tx.CheckEligibility(ctx, c); err != nil {
            return err
        }
        if err := tx.AppendAudit(ctx, c); err != nil {
            return err
        }
        return tx.SaveCompletion(ctx, c)
    })
}
```

The interfaces carry obligations that a production implementation must enforce. Scope the request-key uniqueness rule to the tenant, enforce one completion per attempt, and reject reuse of a request key for another attempt. `CheckEligibility` must validate the evidence's tenant, domain, attempt, accepted policy, and freshness before the transaction commits. It must also reject an attempt that was canceled or superseded. All fields in `Completion` are strings, so the equality check is valid Go; equality intentionally treats a changed principal or evidence reference as a conflict requiring review.

Atomicity is local.

For this example, place the completion event and decision in the same transactional store, with permissions that prevent ordinary application paths from rewriting audit events. If a separate retained archive is required, add a transactional export queue and reconcile archived receipts against committed events. Declare whether onboarding may complete before archival acknowledgment: where the custody policy requires acknowledgment first, represent an awaiting-archive state and delay completion. Two independent writes do not satisfy that policy by themselves.

Verify the failure boundaries before deployment: concurrent retries should produce one logical completion; a conflicting request should fail; an audit-write failure should leave the attempt incomplete; and an export interruption should remain visible until reconciliation establishes custody. Track unresolved attempts, archive acknowledgment lag, and missing evidence references as operational signals. Exercise evidence retrieval during recovery testing as well as checking that the application starts.

## Rejected option and its valid use case

Reject searchable logs as the sole authority for onboarding completion in this design. Unless the logging system has independently established custody, retention, and completeness guarantees that satisfy the policy, its search interface cannot justify the stronger claim that every approved change remains attributable. A convenient dashboard is insufficient evidence of that guarantee.

Logs still have a valid and valuable use case: investigating a delayed verification or locating an executor error through a correlation identifier. A system whose logging infrastructure demonstrably meets the audit policy could assign it a broader role; the decision should follow verified guarantees, not the label on the storage service.

For school-domain admission, keep the final rule narrow: complete onboarding only when its required control proof, attributed history, and scoped mail evidence are durably linked to the same attempt. Record the limits of that decision. Mail-authentication evidence supports a deliverability assessment; it does not promise delivery or replace the organization's compliance judgment.

## References

- RFC 7489, Domain-based Message Authentication, Reporting, and Conformance (DMARC), including domain alignment, aggregate reporting, receiver policy, and privacy considerations: https://datatracker.ietf.org/doc/html/rfc7489
