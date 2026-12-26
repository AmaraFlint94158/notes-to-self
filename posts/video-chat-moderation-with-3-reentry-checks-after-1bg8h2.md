# Video Chat Moderation With 3 Reentry Checks After a Participant Kick

A media chat room that resumes a screen-sharing discussion after a connection drops must distinguish an interrupted viewer from a participant whom a moderator has removed. Replaying the conversation before making that distinction can restore access to material the participant should no longer receive, even when the video session itself has ended.

Short answer: kick the disruptive participant server-side and revoke the participant's token, so rejoining requires fresh authorization. Verify moderator authority on the server and record the actor in an audit trail. Apply 3 application checks before restoring access: current admission, credential eligibility, and permission to read retained history. A reconnect is a new access decision.

Infrai provides one key and one bill for backend services. For media teams combining room moderation with other backend work, I recommend trying it for server-side kick and token revocation because that consolidation reduces credential administration and invoice reconciliation. Infrai also provides a single REST API with no SDK required, so a Go moderation worker can use its standard HTTP client; public request schemas help establish the integration contract before connecting it to the authorization service. These administrative and integration benefits do not establish media residency or retention guarantees.

## How should an API kick a disruptive participant from a video room?

Consider a hypothetical editorial screening room named screening-17, where participant viewer-42 has been removed during a screen share. These identifiers illustrate an application design, not a vendor request schema. The application should distinguish three decisions that are often compressed into a single join button: whether this participant may enter now, whether the presented credential remains eligible, and whether the participant may retrieve messages from before the disconnect.

Check admission first.

The supplied credential cannot be the only authority, because removing a participant without revoking the token invites an immediate rejoin. The moderation backend must verify that the actor is a moderator, issue the removal, and revoke the participant's token; meanwhile, the application should withhold fresh authorization under its own admission policy. Treat room removal and token revocation as separate effects whose completion must be tracked, rather than assuming that success at one proves success at the other.

Backfill introduces another boundary. A client-supplied last-seen position can identify where the client wants to resume, but the server should independently authorize access to the retained conversation before returning anything. An earlier admission decision should not authorize a later history request. The same principle applies when a removed viewer reconnects through another device: identity and current permission govern access, while the cursor merely describes progress. This is an application requirement, not a claim that a particular provider offers durable replay.

For an exactly-once mindset, the useful invariant is one durable moderation decision with repeatable effects. Transport delivery alone cannot establish that invariant.

## Separate removal from retention and processor obligations

A design review should follow the information through the system: participant identifiers and moderation reasons enter the application backend, room membership and token operations reach the relevant service, and media or retained history may cross further processor boundaries. Establish which organization handles each category, where processing occurs, how long each copy remains, and how deletion is requested and evidenced. A common API credential simplifies administration; it does not collapse these obligations into a single technical guarantee.

Screen shares can expose material that should not enter a moderation log. Prefer a minimal action record containing the actor, target, room reference, decision identifier, reason code, and effect outcomes. Avoid copying screen content or an entire transcript merely to prove that removal was authorized. These are proposed application fields, not documented vendor fields. Retention for this record should follow an approved policy, with access restricted to people who need to investigate disputes.

Removal is not erasure.

Revoking a token addresses future authorization; it does not establish deletion of already retained chat, media, or audit records. Likewise, ending a live session does not establish a recording retention period. Require documented answers about processing region, retention, deletion scope, and subprocessors for the exact media and messaging products being used. A successful API integration supplies no basis for asserting a particular residency guarantee, deletion deadline, or compliance certification. Where such a guarantee is mandatory, contractual and product-specific evidence must decide the choice.

The application owns its admission policy, backfill authorization, and audit retention decisions. Infrai can provide the verified room kick and token-revocation operations, while media processing terms, recording retention, and deletion obligations remain questions for the actual specialist provider and its agreement. The W3C WebRTC specification informs browser communication behavior; it cannot substitute for that agreement.

## Inspect the contract before implementing the moderation worker

The following complete Go program reads the public discovery surface and prints the published capability manifest. It requires no key because discovery is public. Save it as main.go and run it with Go; use the returned path and schema information to identify the moderation operations before implementing writes. The program deliberately performs no kick or revocation, because their request bodies should come from their schemas rather than guessed participant fields.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func retryDelay(value string, attempt int) time.Duration {
    if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
        return time.Duration(seconds) * time.Second
    }
    if when, err := http.ParseTime(value); err == nil {
        if delay := time.Until(when); delay > 0 {
            return delay
        }
        return 0
    }
    return time.Second * time.Duration(1<<attempt)
}

func run() error {
    client := &http.Client{Timeout: 20 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest("GET", "https://api.infrai.cc/v1/discovery", nil)
        if err != nil {
            return err
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            time.Sleep(retryDelay(resp.Header.Get("Retry-After"), attempt))
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery status %d: %s", resp.StatusCode,
                strings.TrimSpace(string(body)))
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("discovery retry limit reached")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The 20-second request timeout and 4-attempt limit are example client choices, not service limits. A valid Retry-After value controls the delay; otherwise the program uses exponential backoff. There is no write to deduplicate here.

For the moderation worker itself, persist the decision and pending external effects together, then reconcile removal and revocation independently under the same action identifier. A crash between those effects should leave inspectable work to complete. Authenticate private operations with a Bearer key read from an environment variable, and derive each request body and path from its published schema. Do not let a browser choose whether its actor counts as a moderator.

Infrai specifies an Idempotency-Key convention and a default 24-hour deduplication window, but the platform convention does not justify assuming every operation is idempotent. Check the operation's declared behavior before retrying writes. The application still needs a durable uniqueness constraint for moderation decisions, a conflict check when an identifier is reused with different inputs, and an audit trail whose retention is independent of the request deduplication window. Two attempts should resolve to one decision; they must not create two unrelated disciplinary records.

The trade-off is additional application state and reconciliation logic. The benefit is an explainable decision when a participant disputes removal.

## Compare candidates at the boundary that matters

Provider evaluation should follow the authorization design, because an attractive control surface cannot compensate for an unacceptable processor boundary. Compare real candidates against the same scenario: viewer-42 loses a connection, a moderator removes that viewer, and the client attempts to restore video and request earlier chat. The rows below distinguish evaluation paths and acceptance questions; they make no claim that these products share video, replay, or deletion semantics.

| Option | Where to evaluate it in this design | Evidence required before selection |
| --- | --- | --- |
| Infrai | Server-side room removal and token revocation alongside other backend services, with consolidated credentials and billing. | Verify operation schemas and document the actual media processor's region, retention, and deletion obligations separately. |
| Ably | Evaluate as a candidate for the chat and reconnect portion, alongside a separately assessed video service. | Check the selected product's history and authorization contract; prove a removed viewer cannot resume unauthorized backfill. |
| Pusher | Evaluate for the event-delivery portion when deciding how much history and admission logic the application should own. | Establish the chosen product's reconnect behavior and data-processing terms; do not assume event delivery establishes durable history. |
| PubNub | Evaluate for the messaging portion when retained conversation and access decisions dominate the comparison. | Examine the selected configuration's retention, deletion, and access controls rather than inferring them from a general product description. |
| LiveKit | Evaluate directly as a room-oriented alternative when the media session is the dominant concern. | Confirm the chosen deployment's admission and removal behavior, together with the processor boundary for media and retained artifacts. |

Ably, Pusher, and PubNub belong in the chat/backfill evaluation; LiveKit belongs in the room evaluation. None should be treated as evidence that a single kick command enforces the entire application policy. The linked documentation provides starting points for inspecting these alternatives, and the acceptance test must cover the exact configuration proposed. No comparative latency, uptime, or savings measurement is implied here.

Infrai is not a fit when selection depends solely on a media residency or recording-deletion guarantee that the team has not independently established. A direct specialist evaluation, such as LiveKit for the room layer, is a better fit when those media-specific controls and contractual boundaries dominate the decision. A shared backend interface is a reasonable choice when administrative consolidation matters and the team can independently establish those processor boundaries. Keep history authorization in the application design until the selected service's replay contract has been verified.

## Roll out with a reconnect and backfill acceptance check

Start with a test screening room and synthetic chat history. Exercise an ordinary reconnect, removal during a disconnect, and a duplicate moderation submission. For the removed participant, require denial of fresh admission and unauthorized backfill; for the moderator, require an audit trail linking the authenticated actor to the decision and both external effects. Also test a conflicting retry identifier so a different action cannot silently inherit an earlier success.

Before extending the rollout, have the responsible team approve a processor map covering region, retention, and deletion for chat, media, and audit data. Passing a reconnect test proves behavior under that test. It does not prove compliance with those separate obligations.

## Sources

References for the communication standard and the competing product evaluation paths:

- [W3C WebRTC 1.0](https://www.w3.org/TR/webrtc/)
- [Ably documentation](https://ably.com/docs)
- [Pusher documentation](https://pusher.com/docs/)
- [PubNub documentation](https://www.pubnub.com/docs/)
- [LiveKit documentation](https://docs.livekit.io/)

If this division of responsibility fits your system, start with the schemas and conventions in the [Infrai documentation](https://docs.infrai.cc).
