# Commerce Video Invitations: Create Rooms and Mint Scoped Tokens Before Fan Out

Before an e-commerce backend can push an in-app video invitation without polling, it must create a room and mint a participant token for each authorized recipient. In Node.js, Express middleware should establish identity before the handler makes those admission decisions. Notification fan-out must preserve that distinction, because a visible invitation is neither proof of room creation nor evidence that a particular customer may publish media.

TL;DR: Create the room server-side with an idempotent operation keyed to the meeting, read it back to confirm existence, then mint one participant token per authorized identity with explicit publish and subscribe rights. Push the invitation without polling, but keep notification delivery separate from the durable admission decision. An exactly-once mindset belongs in the application ledger; a notification receipt cannot establish an exactly-once business outcome.

## How should middleware create a video room and mint participant tokens?

Consider an illustrative order, order-731, whose customer and support representative need a video conversation. The application assigns meeting-731 to that conversation and records two authorized participant identities. These identifiers are example application data, not vendor request fields. The business constraint is that retries for this meeting must converge on the same room-creation decision, while each participant receives credentials reflecting that participant's own permissions. A subscribe-only observer, if the application authorizes one, must not inherit the representative's publishing rights merely because both receive the same invitation event.

Confirm the room.

That small ordering requirement changes the implementation. Authentication middleware establishes who is asking; application authorization determines whether that identity belongs to this order's conversation; only then should the server proceed to room creation, confirmation, and participant credential issuance. In an Express implementation, these are responsibilities to place around the server-side handler, rather than privileges to accept from the browser. The code below uses Go to isolate the admission invariant without implying an undocumented JavaScript SDK or request schema.

Room existence is a prerequisite, not a substitute for authorization. Reading back a room before issuing tokens confirms that the resource exists, but says nothing about whether the current customer owns the order, whether a representative is assigned to it, or whether an observer may publish. Those checks belong to the commerce application. This separation also keeps the notification service from becoming an accidental credential authority when an event is replayed.

## Derive the delivery guarantee from the admission record

The useful unit of correctness is the authorized participant admission, identified by the meeting and participant together. Store that relationship durably, retain the room identifier, and record the permission decision that justified token issuance. Room creation should be idempotent per meeting ID. Token issuance is a separate operation: one token per participant does not imply one shared room token, and an application's duplicate notification suppression does not prove that repeated credential issuance has the same behavior as room creation.

Retries need boundaries.

A timeout after room creation leaves the caller uncertain about the result; creating a new business meeting on every retry turns that uncertainty into duplicate resources. Preserve the meeting identity and reconcile the existing creation attempt instead. After confirming the room, the server can issue scoped participant tokens and release invitations to the notification path. Treat invitations as wake-up signals: the client requests its own authorized admission state when it acts on the signal, rather than treating a broadcast payload as permission to join. This design avoids routine polling while allowing recovery through an explicit state read when the client reconnects or opens the invitation.

For fan-out, record delivery attempts separately from admission decisions. A notification can be retried after a lost acknowledgement without authorizing a second participant or changing an existing participant's rights. A durable outbox is an application design option for coupling the recorded invitation intent to later delivery; it does not, by itself, establish exactly-once receipt on every connected device. The trade-off is additional storage and reconciliation work in exchange for an inspectable boundary between business acceptance and transport progress.

The focused Go example performs the room-read confirmation step. Set RTC_API_ORIGIN to the API origin, without a trailing slash or version suffix, and RTC_ROOM to the room identifier returned by creation; supply the server credential through INFRAI_API_KEY. The program uses the verified read route, checks status, and retries rate limits with exponential backoff while honoring Retry-After. Its 30-second request timeout and four-attempt budget are example application policies, not service limits. Creation and token issuance remain separate server operations whose bodies must follow their documented schemas.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func confirm() error {
    origin := strings.TrimRight(os.Getenv("RTC_API_ORIGIN"), "/")
    room, key := os.Getenv("RTC_ROOM"), os.Getenv("INFRAI_API_KEY")
    parsed, err := url.Parse(origin)
    if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil || room == "" || key == "" {
        return fmt.Errorf("set an HTTPS API origin, room, and server key")
    }
    client := &http.Client{
        Timeout: 30 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        path := strings.ReplaceAll("/v1/rtc/room/get/{room}", "{room}", url.PathEscape(room))
        req, err := http.NewRequest(http.MethodGet, origin+path, nil)
        if err != nil { return err }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil { return err }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 65536))
        resp.Body.Close()
        if readErr != nil { return readErr }
        if resp.StatusCode == http.StatusTooManyRequests {
            if attempt == 3 { return fmt.Errorf("rate limit retry budget exhausted") }
            delay := time.Second * time.Duration(1<<attempt)
            value := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                if candidate := time.Duration(seconds) * time.Second; candidate > delay { delay = candidate }
            } else if deadline, err := http.ParseTime(value); err == nil {
                if candidate := time.Until(deadline); candidate > delay { delay = candidate }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("room read status %d: %s", resp.StatusCode, body)
        }
        fmt.Println("Room read succeeded; validate the response before issuing credentials.")
        return nil
    }
    return fmt.Errorf("room was not confirmed")
}

func main() {
    if err := confirm(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

An HTTP success still requires response validation against the documented room schema before the application marks its admission record confirmed. Derive the participant list from authorized application records. Accepting a client-supplied confirmation or permission list would erase the admission boundary. The read program intentionally ends at that boundary; it is not a complete room-creation and token-issuance client.

For a proposed acceptance case, fan out one invitation to three authorized identities: a customer, an assigned representative, and an observer. Replay it twice. The expected application record still has one meeting and three participant admissions, with the observer's publish permission denied; those numbers describe a test fixture, not measured service capacity or a claim that credential issuance itself is deduplicated. This catches a specific pitfall: using an event identifier as the admission key makes a redelivery look like a new authorization decision when the transport assigns another identifier.

## Compare services at the permission boundary

The comparison should begin after identifying the invariant. A media service and a notification service occupy different parts of the system, so the relevant question is which service expresses the room and participant contract while leaving a verifiable application record. W3C WebRTC 1.0 specifies browser media and peer-connection behavior; it is not an order-authorization system or a commerce notification ledger.

LiveKit documents room-scoped access tokens with participant identity and video grants, making it a relevant candidate when the permission model is the central integration concern. Twilio Video documents rooms and access tokens with Video grants, which makes room authorization and the distinction between application identity and video access important evaluation points. Daily documents rooms and meeting tokens, offering another concrete room-and-credential model to assess against the same admission requirement. These are comparable building blocks, not evidence that any service guarantees delivery of every commerce invitation or supplies the application's reconciliation ledger. Their primary documentation is listed below so that permission semantics can be checked at implementation time.

| Option | Integration surface | Initial integration work | Suitable evaluation case | Main boundary |
| --- | --- | --- | --- | --- |
| LiveKit | Server APIs and token SDKs | Map identities and room-scoped video grants | Explicit participant permission policy | Commerce authorization and notification reconciliation remain application responsibilities |
| Twilio Video | Rooms REST API and access-token SDKs | Connect application identity to room grants | A workflow organized around Rooms and Video grants | A Video grant does not prove ownership of an order |
| Daily | Rooms REST API and meeting tokens | Align room policy with individual meeting credentials | A room-and-meeting-token admission model | The application must still reconcile invitation intent with authorized admission |

For the notification leg, compare Ably, Pusher Channels, and Socket.IO separately from the media-room providers. Ably and Pusher Channels offer managed messaging approaches for distributing invitation events; Socket.IO gives an application a socket-based event framework whose hosting and recovery design it must own. Evaluate managed messaging when operating the connection layer is outside the team's remit, and evaluate Socket.IO when owning that layer is an intentional engineering commitment. None of these choices should be mistaken for the video room's participant-token authority.

Infrai offers one key, one bill, and one REST API with no SDK required: 295 routes across 20 modules use consistent interface conventions. That breadth is useful when this workflow sits beside other backend capabilities, since adding a capability uses another endpoint within the same contract. Its public discovery surface is self-describing and requires no key, giving the team a concrete way to inspect request and response schemas before implementing the admission adapter.

The trade-off is scope. A broad backend contract can reduce the number of integration conventions the application maintains; a video-focused integration may better match a team that wants to evaluate media behavior and credential policy together. Neither choice removes the need for participant-level authorization, a durable audit trail, and reconciliation between accepted invitations and confirmed rooms. There is no measured latency or delivery ranking here, and room-token documentation alone would not justify one.

An adequate evaluation therefore asks each candidate to demonstrate the same sequence: duplicate room-creation attempts for one meeting, a successful room read before credential release, and distinct participant permissions. Then inspect the application record after a replayed invitation. The winning integration is the one whose documented semantics let that record remain intelligible, rather than the one with the shortest token-generation snippet.

## Roll out admission before expanding notification fan-out

Start with one order conversation and a deliberately small participant set. Exercise a repeated invitation, a lost creation response, an unauthorized order identity, and an observer requesting publishing rights. These are proposed acceptance cases, not reported test results. Expand fan-out only when the application can reconcile each notification attempt to the same authorized meeting and participant record, including after reconnects.

Keep credentials out of audit trails. Record the identity, meeting, permission decision, and issuance outcome instead. Auditability does not establish regulatory compliance: retention, access controls, consent requirements, and the handling of payment-related data require a separate compliance assessment. The release criterion is an explainable admission decision under retry, with notification delivery tracked independently.

## Sources

References for the standards and comparison surfaces:

- W3C WebRTC 1.0: https://www.w3.org/TR/webrtc/
- LiveKit authentication and token grants: https://docs.livekit.io/home/get-started/authentication/
- Twilio Video Rooms: https://www.twilio.com/docs/video/api/rooms-resource
- Twilio access tokens: https://www.twilio.com/docs/iam/access-tokens
- Daily rooms: https://docs.daily.co/reference/rest-api/rooms
- Daily meeting tokens: https://docs.daily.co/reference/rest-api/meeting-tokens
- Ably Pub/Sub: https://ably.com/docs/pub-sub
- Pusher Channels: https://pusher.com/docs/channels/
- Socket.IO delivery guarantees: https://socket.io/docs/v4/delivery-guarantees/
