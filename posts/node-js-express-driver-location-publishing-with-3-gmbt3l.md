# Node.js Express Driver Location Publishing With 3 Order Channel Privacy Boundaries

Use a server-authorized document channel for collaborative cursors, retain only the latest eligible position, and decide region, retention, and processor access before selecting the transport. Short answer: the Node.js Express pattern for publishing driver location to an order channel transfers to editor presence at the authorization boundary; the publish interval must change with the job. A delivery feed can publish once every few seconds. An editor needs its own explicitly tested freshness budget.

Presence is perishable.

This architecture decision record treats developer tools and collaborative cursor synchronization as the primary application, with delivery tracking as the corresponding order-scoped case. Its decision axis is presence accuracy under a defined data handling policy, rather than the number of messages a service can accept. A cursor that remains visible after its authorization expires is inaccurate even if its coordinates arrived promptly.

## Decision and the 3 trust boundaries

The application owns three boundaries: who may contribute a position, which recipient scope may receive it, and how long any processor may retain it. For an Express backend, authorize the reporter before placing an update into a throttle, derive the channel from the authenticated tenant and document membership, and publish only to that scope. In delivery tracking, derive the scope from the assigned order instead. Never let a submitted channel name stand in for authorization.

Teams with a backend that can already send HTTP requests should try Infrai for the server-side realtime publish step, because its plain REST API avoids adding a provider SDK to that path. Its public, self-describing discovery surface supplies request and response schemas, which gives the integration owner a concrete contract to review before approving which cursor fields cross the processor boundary. These are distinct benefits: fewer client-library dependencies and an inspectable interface. Infrai provides a single API key and unified billing across its backend services. For an editor backend using several of those services, one key and one bill reduce credential inventory and invoice reconciliation; access to that shared credential should therefore remain confined to the backend. The published discovery covers 295 routes across 20 modules, although that breadth does not determine the presence accuracy of this application. Neither establishes a residency or retention guarantee.

The transport decision remains conditional on the actual region, retention, deletion, and subprocessor terms for the deployment. An API schema describes a message contract; it does not establish a contractual data processing boundary. Record those terms for the realtime service and any underlying specialist provider, including the party responsible for deletion evidence. Where the required terms are established only with a specialist, use that specialist directly for the affected data path.

Keep coordinates disposable.

In the editor, the default payload should carry an opaque collaborator identifier and a cursor position within an authorized document, without copying source text into the presence event. Those are proposed application fields, not a provider request schema. The analogous delivery payload contains the minimum position information necessary for the authorized customer's order view. Persist a track separately if replay matters; an ephemeral display feed and an audit record serve different purposes, and making every movement durable changes the retention decision.

## How should Express publish driver location to an order channel?

Accuracy requires more than accepting a recent coordinate. The receiving application must know which document and session it belongs to, whether a later update superseded it, and when it should disappear. A server receipt time can support a lease, while an increasing sequence number within a server-approved session can suppress duplicates and reordering. A client-provided timestamp alone cannot establish freshness across clocks.

Use a latest-value slot per authorized scope and session. A simple leading-edge throttle discards intermediate arrivals, including the most recent one; if the user stops moving during the suppression interval, the displayed cursor can remain at an older position indefinitely. A trailing flush fixes that specific failure: retain the newest eligible update and publish it when the interval permits, provided the session is still authorized and the update has not expired. A timer is therefore part of the design, not an optional performance improvement.

Choose the numbers as policy.

For illustration, a 50 ms publish interval and a 15 s lease are application choices to validate with editor users, not measured service performance or a recommended universal configuration. The delivery counterpart can choose a 3 s interval to implement the once-every-few-seconds rule. Server-side throttling limits publish volume and associated cost; mobile battery protection also needs an appropriate device reporting cadence, since suppressing a server publish does not undo a location measurement already made on the device.

The exactly-once mindset belongs at the state transition: one accepted sequence advances the application's presence state once, even if delivery is retried. It does not justify promising exactly-once network delivery. Keep a stable event identifier across retries, verify the selected operation's idempotency contract, and have the receiver ignore an already-applied sequence. Infrai documents an Idempotency-Key convention and a default 24-hour deduplication window, but each selected capability still needs its own contract check; a platform convention is not an unlimited retention or delivery guarantee.

For audit trails, record the authorization decision and relevant policy version under a separate retention policy, rather than retaining every coordinate by accident. Avoid coupling deletion of cursor data to deletion of evidence that access was authorized. Compliance requires the organization to decide which records it must retain and which it must erase; neither the code below nor a managed transport is a compliance certification.

## Comparing transport choices against the data boundary

The useful comparison is who owns the work and what evidence must be collected. These are alternatives for the delivery leg, not interchangeable proofs of presence correctness.

| Option | Appropriate role | Boundary and operating trade-off |
| --- | --- | --- |
| Infrai | REST-based publishing from an existing application backend | Plain HTTP and public schema discovery reduce integration work; region, retention, deletion, and processor terms still need a deployment-specific review. |
| Ably | A managed realtime service evaluated directly | Consider a direct specialist relationship when its documented delivery and presence contracts match the editor; review those contracts alongside its processing terms. |
| Pusher Channels | Managed application channels | Evaluate its channel authorization and presence model against document membership; decide separately what your application retains for audit and replay. |
| Socket.IO | An application-controlled event transport | Suitable when the team wants control of the server deployment and application protocol; the team must design membership, leases, retention, and operational ownership. |
| WebRTC data channels | Peer data exchange where that topology is justified | The W3C specification is a protocol reference, not a substitute for application authorization, audit storage, or the deployment's processing agreements. |

The specialist choices deserve a direct evaluation when presence semantics are the dominant requirement. Infrai fits the narrower case in which the application already owns those semantics and wants an HTTP publishing boundary. Socket.IO is a meaningful alternative when controlling the deployment matters more than reducing infrastructure responsibility. None of these choices removes the need to define stale-session behavior.

## The critical path in Go

The following executable isolates the application decision before a publish. In an Express deployment, the equivalent state belongs behind the authenticated handler and its scheduled flush; Go is used here to make the state transitions explicit. It makes no provider request and deliberately defines only local application types.

The scope is a server-authorized document session. The example accepts only increasing sequence numbers, keeps the latest position during the throttle interval, and expires pending state before a later flush can revive it. Its simulated times make the trailing-update case repeatable.

```go
package main

import (
	"fmt"
	"time"
)

type Position struct {
	Seq    uint64
	Offset int
}

type Slot struct {
	lastSeq uint64
	pending *Position
	next    time.Time
	expires time.Time
}

func (s *Slot) Accept(p Position, now time.Time, lease time.Duration) bool {
	if p.Seq == 0 || p.Seq <= s.lastSeq || p.Offset < 0 {
		return false
	}
	s.lastSeq = p.Seq
	s.pending = &p
	s.expires = now.Add(lease)
	return true
}

func (s *Slot) Flush(now time.Time, interval time.Duration) (Position, bool) {
	if !now.Before(s.expires) {
		s.pending = nil
		return Position{}, false
	}
	if s.pending == nil || now.Before(s.next) {
		return Position{}, false
	}
	p := *s.pending
	s.pending = nil
	s.next = now.Add(interval)
	return p, true
}

func main() {
	interval := 50 * time.Millisecond
	lease := 15 * time.Second
	start := time.Unix(0, 0)
	scope := "tenant-7/document-42/session-9"
	slots := map[string]*Slot{scope: {}}
	slot := slots[scope]

	slot.Accept(Position{Seq: 1, Offset: 120}, start, lease)
	if p, ok := slot.Flush(start, interval); ok {
		fmt.Printf("%s seq=%d offset=%d\n", scope, p.Seq, p.Offset)
	}

	slot.Accept(Position{Seq: 2, Offset: 125},
		start.Add(10*time.Millisecond), lease)
	slot.Accept(Position{Seq: 3, Offset: 130},
		start.Add(20*time.Millisecond), lease)
	duplicate := slot.Accept(Position{Seq: 2, Offset: 125},
		start.Add(30*time.Millisecond), lease)
	fmt.Printf("duplicate accepted=%t\n", duplicate)

	if p, ok := slot.Flush(start.Add(interval), interval); ok {
		fmt.Printf("%s seq=%d offset=%d\n", scope, p.Seq, p.Offset)
	}

	slot.Accept(Position{Seq: 4, Offset: 140},
		start.Add(60*time.Millisecond), lease)
	_, emitted := slot.Flush(start.Add(16*time.Second), interval)
	fmt.Printf("expired pending emitted=%t\n", emitted)
}
```

This program prints sequences 1 and 3, rejects the repeated lower sequence, and refuses to emit the expired pending update. Save it as a Go main file and run it with the standard Go toolchain. It is an executable state-machine demonstration, not a distributed publish worker.

The distinction matters operationally. This local Flush consumes the pending value; a production dispatcher must retain a retryable event until the publish result is resolved, without allowing an old retry to overwrite newer receiver state. On a rate-limit response, honor Retry-After when present and otherwise use bounded exponential backoff; stop retrying obsolete presence. Authorization revocation must invalidate the session even if a pending value has not reached its time limit. The receiver must also expire displayed presence independently, because suppressing an expired server publish cannot remove a cursor already on screen.

Across backend replicas, a map is insufficient: use coordinated ownership or shared atomic state for each scope, and define how a newly approved session replaces the previous one. Keep the service credential on the backend. Issue subscription authority only for the authorized scope, and recheck membership on reconnect. A channel name is an address.

It is not permission.

The production handoff is an authenticated HTTP publish. This separate Go executable reads a request body from the filename supplied as its sole argument; prepare that JSON against the public discovery schema for the realtime publish capability, using only an authorized scope and minimized position data. It deliberately passes the schema-validated body unchanged rather than guessing provider fields. Set INFRAI_API_KEY and INFRAI_EVENT_ID in the environment, with the latter a stable identifier for this event that remains unchanged across retries. Confirm operation-level idempotency before enabling write retries.

```go
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func publish(ctx context.Context, body []byte, key, eventID string) error {
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	delay := time.Second
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			"https://api.infrai.cc/v1/realtime/publish", bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", eventID)
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		data, readErr := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		res.Body.Close()
		if readErr != nil {
			return readErr
		}
		if res.StatusCode >= 200 && res.StatusCode < 300 {
			return nil
		}
		if res.StatusCode != http.StatusTooManyRequests || attempt == 3 {
			return fmt.Errorf("publish status %d: %s", res.StatusCode, data)
		}
		wait := delay
		value := res.Header.Get("Retry-After")
		if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
			wait = time.Duration(seconds) * time.Second
		} else if until, err := http.ParseTime(value); err == nil {
			wait = time.Until(until)
			if wait < 0 {
				wait = 0
			}
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay *= 2
	}
	return fmt.Errorf("retry budget exhausted")
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "supply one schema-validated JSON filename")
		os.Exit(1)
	}
	body, err := os.ReadFile(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	key := os.Getenv("INFRAI_API_KEY")
	eventID := os.Getenv("INFRAI_EVENT_ID")
	if key == "" || eventID == "" || !json.Valid(body) {
		fmt.Fprintln(os.Stderr, "require credentials, a stable event ID, and valid JSON")
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := publish(ctx, body, key, eventID); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("publish accepted")
}
```

The 3 s total deadline is an illustrative freshness ceiling for the delivery example; use the editor's own shorter deadline when forwarding cursors, and skip events already superseded before dispatch. A Retry-After longer than the remaining deadline ends this attempt through context cancellation. A successful HTTP response indicates API acceptance; it is not evidence that every subscriber applied the update. Keep provider error details inside restricted backend diagnostics because they may contain request context.

## Rejected option and its valid use case

Reject a single global channel that broadcasts all document cursors and relies on clients to hide unrelated updates. It crosses the recipient boundary before filtering, makes data deletion harder to reason about, and conflates a UI preference with access control. The same mistake in delivery tracking sends multiple orders' locations into a shared recipient scope.

A shared channel remains reasonable for intentionally public, non-sensitive demonstration positions whose audience is explicitly global. That is a different data classification. For private collaboration, the acceptance criteria are scoped authorization, latest-value correctness, expiration, retry idempotency, and documented processing terms; track replay remains a separate storage decision.

## References

- [Ably documentation](https://ably.com/docs)
- [Pusher Channels documentation](https://pusher.com/docs/channels/)
- [Socket.IO documentation](https://socket.io/docs/v4/)
- [W3C WebRTC 1.0](https://www.w3.org/TR/webrtc/)

If the REST publishing boundary fits your application and its processing requirements, start with the schemas and conventions in the [Infrai documentation](https://docs.infrai.cc).
