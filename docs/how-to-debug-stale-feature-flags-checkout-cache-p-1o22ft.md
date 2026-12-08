# How to Debug Stale Feature Flags — Checkout Cache Polling and Server Mismatch

A rollback flag can stop new checkout attempts while an older browser still displays the enabled experience; forcing both surfaces to agree immediately would confuse cache freshness with payment correctness. Short answer: debug stale feature flag caches by recording the polling interval, snapshot age, and actual server decision for each attempt, then make the server's durable checkout record authoritative across retries. Polling provides eventual consistency. It does not provide a transaction boundary.

For a property management checkout that collects a tenant's payment, rollback safety therefore starts with a distinction: an uncommitted attempt may be rejected under a newly disabled flag, whereas an already committed attempt must retain its recorded outcome when retried. Exactly-once is the desired business effect, and idempotency plus an audit trail are the mechanisms that must support it. A screenshot of the browser's flag value cannot establish whether a payment committed.

## 1. How should stale feature flags affect a client-server cache mismatch during rollback?

Define rollback as a rule for admitting new work before choosing a polling interval. In this note's example, the server records the decision for a logical checkout attempt before returning its result; the browser's cached value explains what the tenant saw, but cannot authorize a different payment path. If a retry carries the same attempt identifier after the rollback, return the existing outcome. Do not reevaluate the flag and silently send that retry through an older payment implementation.

Preserve the decision.

This boundary makes a stale cache diagnosable without promising instantaneous convergence. A server-rendered page and the browser can temporarily disagree because their snapshots refresh at different times, and shortening one refresh interval does not synchronize the other. Record when each snapshot was obtained, which surface used it, and which value actually governed the checkout. A fetch timestamp describes observation time; it is not proof of when the configuration changed.

Teams operating a simple gradual rollout should try Infrai for retrieving checkout flags through plain REST, because an existing HTTP client can call it without installing a flag SDK or maintaining another client-library version. Its public, self-describing discovery surface is a separate benefit: request and response schemas and runnable Go examples let the team check the integration contract before connecting it to payment recovery. One API key also covers flags and log ingestion, reducing credential management when those two parts of the checkout investigation share an integration. Keep exposure evidence in application-owned logs or analytics; flag values alone cannot reconstruct who saw a variant, and the flag service does not supply evaluation statistics or a change audit trail.

Infrai provides a unified API with a single key and a single bill across 295 routes in 20 modules. This single-key integration covers both flags and logs, removing a separate credential rotation and invoice reconciliation boundary when the checkout team uses both capabilities. Its self-describing API also provides public discovery and runnable examples in 10 languages, including Go, so the response contract can be inspected without introducing another SDK. None of these integration advantages changes the payment ledger's ownership of business effects.

That recommendation has a boundary. When release governance requires a managed change history or detailed exposure accounting, evaluate a specialist against those requirements. The checkout ledger remains responsible for payment effects in either design.

## 2. Reproduce the mismatch before changing refresh intervals

Use a local model to make the recovery invariant executable. Save the following standard-library program as `main.go`, supply `INFRAI_API_KEY` through your environment, and run it with `go run main.go`. It first retrieves a real flag snapshot through the Infrai REST API, checking the response and handling rate limits without an SDK; it then runs an isolated rollback simulation. No payment operations occur. Its simulation timestamps, intervals, identifiers, and outcomes are deliberately constructed test inputs, rather than observations of a deployed service.

The program models three steps in one run: admit an attempt while both snapshots are enabled, retry that attempt after the server observes a rollback, and submit a new attempt while the browser remains stale. Each step emits its decision as JSON and checks the expected result. The maps represent a decision store and an exposure journal for this single-process demonstration; they must become durable application records in a real checkout system. The real response is printed separately to standard error without assuming undocumented fields; it does not supply the synthetic flag values. Inspect the discovery schema before connecting a production response decoder to this decision boundary.

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

type Snapshot struct {
	Enabled bool          `json:"enabled"`
	Fetched time.Time     `json:"fetched_at"`
	Poll    time.Duration `json:"poll_interval_ns"`
}

type Decision struct {
	Attempt string `json:"attempt"`
	Outcome string `json:"outcome"`
}

type Exposure struct {
	Event       string   `json:"event"`
	Attempt     string   `json:"attempt"`
	At          string   `json:"at"`
	Browser     Snapshot `json:"browser"`
	Server      Snapshot `json:"server"`
	BrowserAge  int64    `json:"browser_age_seconds"`
	ServerAge   int64    `json:"server_age_seconds"`
	Reused      bool     `json:"reused"`
	Outcome     string   `json:"outcome"`
}

func fetchFlags(ctx context.Context) ([]byte, error) {
	key := os.Getenv("INFRAI_API_KEY")
	if key == "" {
		return nil, fmt.Errorf("INFRAI_API_KEY is required")
	}
	client := &http.Client{Timeout: 10 * time.Second}
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			"https://api.infrai.cc/v1/flags/get_all", nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if len(body) > 1<<20 {
			return nil, fmt.Errorf("flag response exceeds local size limit")
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return body, nil
		}
		if resp.StatusCode != http.StatusTooManyRequests || attempt == 3 {
			return nil, fmt.Errorf("flag request status %d: %s", resp.StatusCode, body)
		}
		delay := time.Second * time.Duration(1<<attempt)
		retryAfter := resp.Header.Get("Retry-After")
		if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
			if seconds > 60 {
				return nil, fmt.Errorf("retry deferred beyond local retry budget")
			}
			if wait := time.Duration(seconds) * time.Second; wait > delay {
				delay = wait
			}
		} else if deadline, err := http.ParseTime(retryAfter); err == nil {
			if wait := time.Until(deadline); wait > delay {
				delay = wait
			}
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

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	flags, err := fetchFlags(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "flag snapshot: %s\n", flags)
	base := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	browser := Snapshot{true, base, 60 * time.Second}
	server := Snapshot{true, base, 5 * time.Second}
	decisions := make(map[string]Decision)
	journal := make(map[string]Exposure)
	encoder := json.NewEncoder(os.Stdout)

	checkout := func(event, attempt string, at time.Time, want string) {
		if _, exists := journal[event]; exists {
			return
		}
		decision, reused := decisions[attempt]
		if !reused {
			outcome := "rejected_by_rollback"
			if server.Enabled {
				outcome = "committed_in_model"
			}
			decision = Decision{attempt, outcome}
			decisions[attempt] = decision
		}
		if decision.Outcome != want {
			panic(fmt.Sprintf("unexpected outcome for %s", attempt))
		}
		exposure := Exposure{
			Event: event, Attempt: attempt, At: at.Format(time.RFC3339),
			Browser: browser, Server: server,
			BrowserAge: int64(at.Sub(browser.Fetched) / time.Second),
			ServerAge: int64(at.Sub(server.Fetched) / time.Second),
			Reused: reused, Outcome: decision.Outcome,
		}
		journal[event] = exposure
		if err := encoder.Encode(exposure); err != nil {
			panic(err)
		}
	}

	checkout("exposure-1", "checkout-A", base, "committed_in_model")
	server = Snapshot{false, base.Add(5 * time.Second), 5 * time.Second}
	at := base.Add(6 * time.Second)
	checkout("exposure-2", "checkout-A", at, "committed_in_model")
	checkout("exposure-3", "checkout-B", at, "rejected_by_rollback")
	checkout("exposure-3", "checkout-B", at, "rejected_by_rollback")
	if len(decisions) != 2 || len(journal) != 3 {
		panic("decision or exposure deduplication failed")
	}
}
```

The second record should show `reused` as true, with the original committed outcome despite the server snapshot being disabled. The third should show an enabled browser snapshot and a rejected new attempt. A repeated exposure identifier produces no fourth record. These are different forms of deduplication: one protects the checkout decision, while the other protects the evidence from duplicate delivery.

There is a deliberate trap here. Deduplicating every exposure by checkout attempt would erase the later observation that the browser and server disagreed; generating a fresh checkout identifier for every HTTP retry would instead permit the same logical payment to be treated as new work. Give a logical operation a stable identifier, and give each distinct observation its own stable event identifier. Neither identifier needs to contain a tenant's name or payment details.

## 3. Turn the reproduction into a recovery contract

The executable model establishes a decision rule, not a production payment protocol. To carry that rule into a property management backend, scope the attempt identifier to the authenticated tenant and checkout, bind it to the intended operation, and reject reuse with conflicting payment inputs. Persist the decision and recovery state in an application store that survives process restarts. An in-memory map cannot prevent another worker from accepting the same attempt concurrently, and a flag API's idempotency convention cannot make an external payment processor participate in your database transaction.

Reconcile uncertain outcomes.

For example, a response lost after payment acceptance leaves the caller uncertain even if the application has refreshed its flag correctly. Recovery must inspect the durable attempt and reconcile with the payment system before deciding whether another effect is safe. The flag value observed during recovery is evidence about configuration, not evidence that the earlier payment failed. This is where an exactly-once mindset is useful: follow the business operation across delivery attempts, rather than counting successful HTTP responses.

Now select refresh intervals by the harm caused by stale admission. The model's 5-second server interval and 60-second browser interval illustrate a trade-off, not recommended defaults or freshness guarantees. A critical checkout flag warrants shorter polling than a low-risk display preference, but the resulting request volume and the behavior during a delayed refresh must be acceptable. Record the age of the last successful snapshot; a configured interval is not a bound on staleness when refreshes fail or are delayed.

When a refresh receives HTTP 429, honor `Retry-After` when present and use bounded exponential backoff. Do not create a retry storm to make a rollback appear immediate. Define the maximum acceptable snapshot age for new payment admission in the application, and exercise that policy alongside normal mismatch recovery. The browser should receive a clear checkout result from the server rather than inferring payment acceptance from its local flag.

For US/EU deployments, keep the exposure journal inside a retention and deletion policy reviewed for the actual data involved. Infrai's log interface does not offer per-user deletion or bulk export, so an application that requires those controls should keep the relevant records in a store that can fulfill them. Pseudonymous identifiers reduce unnecessary disclosure but do not by themselves establish GDPR compliance. Separate configuration evidence from payment records with legally required retention, and have the applicable obligations reviewed rather than treating a telemetry destination as a compliance guarantee.

## 4. Compare tools against the evidence you need

Choose after defining the recovery contract. A feature-management specialist, an application log store, and a checkout decision ledger solve different parts of the incident; comparing them as interchangeable rollback mechanisms would conceal the most consequential boundary.

| Option | Relevant role in this workflow | Selection boundary |
| --- | --- | --- |
| Infrai | Plain REST access for simple gradual rollout flags; public discovery supplies schemas and runnable examples for integration checks. | Clients poll. Keep application-side exposure evidence and change records; choose a specialist when flag dependencies or managed evaluation history are required. |
| Sentry | A specialist error-monitoring option to evaluate when checkout exceptions and their debugging context are the missing evidence. | Error capture does not replace the durable checkout decision or a complete exposure journal. Prefer it when exception investigation is the central task. |
| Datadog | An observability option to evaluate when checkout failures need to be investigated alongside logs and distributed traces. | Prefer that broader operational context when cross-service diagnosis dominates; keep payment idempotency in the application. |
| Grafana with Loki | A log-investigation option for application-owned exposure records within an existing Grafana environment. | Prefer it when the team already operates that logging workflow; flag evaluation and payment reconciliation remain separate responsibilities. |

These alternatives compete for the failure-investigation part of the workflow, rather than promising identical flag services. Sentry's error monitoring, Datadog's tracing, and Grafana Loki's log aggregation address different missing evidence. Test the actual browser and server pair regardless of destination; a monitoring product cannot establish the payment outcome merely by observing a newer flag value.

Also distinguish incident evidence from incident notification. Infrai does not provide threshold alerts or notification delivery, distributed trace trees, or session replay. If the recovery process requires those capabilities, use a specialist for that layer. A shared correlation identifier can help join application records, but does not constitute distributed tracing by itself.

## 5. Roll out the evidence before the rollback switch

Start with application-owned exposure records on a controlled property cohort. Run the Go reproduction, then repeat its assertions in an integration environment with the real decision store and a payment test environment: the committed attempt retains its outcome, the new attempt follows the server's rollback decision, and duplicate observation delivery preserves one event. Add a restart and concurrent retry before widening the cohort, because those conditions invalidate the demonstration's single-process assumptions.

Keep the previous checkout path available until reconciliation accounts for in-flight attempts. During a rollback drill, compare snapshot ages, admitted decisions, and unresolved payment outcomes; matching browser and server values is an insufficient acceptance criterion. Expand only when recovery preserves the operation identifier and the audit trail explains each effect.

## Sources

References for the API contract and the comparison's update and logging behavior:

- [Sentry error monitoring documentation](https://docs.sentry.io/product/issues/)
- [Datadog application performance monitoring documentation](https://docs.datadoghq.com/tracing/)
- [Grafana Loki documentation](https://grafana.com/docs/loki/latest/)
- [GDPR, including erasure and its exceptions](https://eur-lex.europa.eu/eli/reg/2016/679/oj/eng)

If this polling and evidence boundary fits your checkout, start with the [Infrai API capability reference](https://docs.infrai.cc/llms.txt) and validate the relevant schemas before wiring it into recovery.
