// Request wait queue.
//
// Two limits are enforced before a request reaches the upstream:
//
//  1. account slots — the pool serves one request per account at a time, so a
//     saturated pool must either reject new work or make it wait;
//  2. upstream in-flight budget — the upstream render queue does not consume
//     arbitrary bursts, so the gateway caps how many renders it has outstanding
//     at once instead of pushing everything upstream.
//
// acquireAccount registers a waiter, sleeps until accountRelease (or a job
// finishing) signals, then whoever finds a free slot first takes it. Claiming
// is atomic under store.mu, so a wake-up never hands the same slot out twice.
//
// The queue is deliberately ephemeral: a restart drops waiters, which is
// correct because the HTTP requests that were waiting are gone too. Only
// aggregate counters survive, for the panel.

package main

import (
	"context"
	"sync"
	"time"
)

// queueWaitMax is the default wait budget for a queued request, in seconds.
const queueWaitMax = 120

type waitQueue struct {
	// mu is a leaf lock: never held across I/O or a store call.
	mu      sync.Mutex
	release chan struct{} // closed and replaced on every release
	waiters int
	peak    int
}

var queue = newWaitQueue()

func newWaitQueue() *waitQueue {
	return &waitQueue{release: make(chan struct{})}
}

// enter registers one waiting request. It returns the channel that fires when
// a slot may have freed up, plus a stop func that unregisters.
func (q *waitQueue) enter(notify chan struct{}) (stop func()) {
	q.mu.Lock()
	ch := q.release
	q.waiters++
	if q.waiters > q.peak {
		q.peak = q.waiters
	}
	q.mu.Unlock()

	done := make(chan struct{})
	go func() {
		select {
		case <-ch:
			close(notify)
		case <-done:
		}
	}()
	return func() {
		close(done)
		q.mu.Lock()
		q.waiters--
		q.mu.Unlock()
	}
}

// depth is the number of requests currently waiting for a slot.
func (q *waitQueue) depth() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.waiters
}

// signal wakes every waiter. Each retries the claim and the first one to find a
// free slot takes it.
func (q *waitQueue) signal() {
	q.mu.Lock()
	close(q.release)
	q.release = make(chan struct{})
	q.mu.Unlock()
}

// inflightRenders counts video jobs this gateway has running upstream. It is
// recomputed from the job table so a restart cannot leave it stuck.
func inflightRenders() int {
	store.mu.Lock()
	defer store.mu.Unlock()
	n := 0
	for _, v := range store.Videos {
		if v.Status == "running" {
			n++
		}
	}
	return n
}

// renderBudget reports the configured cap on concurrent upstream renders.
// 0 or less means uncapped — the default, since the upstream render queue is
// shared with other users and effectively unbounded: holding renders back
// locally only delays output without helping anyone. The cap stays as an
// optional fuse for operators who want to throttle deliberately.
func renderBudget() int {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.Settings.MaxInflightRenders
}

// hasRenderSlot reports whether a new video job may be submitted upstream.
func hasRenderSlot() bool {
	cap := renderBudget()
	if cap <= 0 {
		return true // uncapped
	}
	return inflightRenders() < cap
}

// claimUsableAccount claims the longest-idle account and guarantees its access
// token is fresh: expired tokens are refreshed on the spot, and an account
// whose refresh fails is skipped for the next candidate (up to 3 attempts).
// A nil return means no usable account exists right now.
func claimUsableAccount() *Account {
	for tries := 0; tries < 3; tries++ {
		acc := claimIdleAccount()
		if acc == nil {
			return nil
		}
		if acc.AccessToken != "" && acc.TokenExp-time.Now().UnixMilli() >= 120000 {
			store.save()
			return acc
		}
		if err := accountRefresh(acc); err != nil {
			doLog("warn", "queued pick: refresh failed, trying next account",
				map[string]interface{}{"id": acc.ID, "err": err.Error()})
			// accountRefresh already marked it expired; do not hand it out
			continue
		}
		store.save()
		return acc
	}
	return nil
}

// acquireAccount waits until an account is free AND, when waitRender is set, a
// render slot is available. It returns nil when the pool is empty or the wait
// budget expires. The caller owns the returned account and must release it.
func acquireAccount(ctx context.Context, waitRender bool) (*Account, int) {
	waitMax := time.Duration(renderQueueTimeoutSec()) * time.Second
	if waitMax <= 0 {
		waitMax = queueWaitMax * time.Second
	}
	deadline := time.Now().Add(waitMax)

	ahead := 0
	refreshed := false
	notify := make(chan struct{})
	stop := queue.enter(notify)
	defer stop()

	for {
		store.mu.Lock()
		nAccounts := len(store.Accounts)
		enabled := store.Settings.QueueEnabled
		store.mu.Unlock()

		if nAccounts == 0 {
			return nil, 0 // empty pool: nothing to wait for
		}
		if !enabled {
			// queuing disabled: behave like before, take it or leave it
			return claimUsableAccount(), 0
		}

		slotOK := true
		if waitRender && !hasRenderSlot() {
			slotOK = false
		}
		if slotOK {
			if acc := claimUsableAccount(); acc != nil {
				if ahead > 0 {
					doLog("info", "queued request served", map[string]interface{}{"waitedAhead": ahead})
				}
				return acc, ahead
			}
		}

		if ahead == 0 {
			ahead = queue.depth()
			if ahead > 0 {
				doLog("info", "request queued", map[string]interface{}{"position": ahead + 1})
			}
		}
		if time.Now().After(deadline) {
			doLog("warn", "queue timeout", map[string]interface{}{"waitedAhead": ahead, "renderSlot": slotOK})
			return nil, ahead
		}
		if !refreshed {
			refreshed = true
			store.mu.Lock()
			all := append([]*Account{}, store.Accounts...)
			store.mu.Unlock()
			// A pool where every account is expired/errored will never free up
			// on its own; one refresh pass covers that.
			go func() {
				for _, a := range all {
					accountRefresh(a)
				}
				queue.signal()
			}()
		}
		// The 1s poll covers a release that happened between the failed claim
		// and registering for the signal.
		timer := time.NewTimer(time.Second)
		select {
		case <-notify:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ahead
		}
		timer.Stop()
	}
}

// renderQueueTimeoutSec is the wait budget for a queued request.
func renderQueueTimeoutSec() int {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.Settings.QueueTimeoutSec <= 0 {
		return queueWaitMax
	}
	return store.Settings.QueueTimeoutSec
}

// queueStats projects the queue and pool occupancy for the admin panel.
func queueStats() map[string]interface{} {
	store.mu.Lock()
	busy, idle, total := 0, 0, len(store.Accounts)
	for _, a := range store.Accounts {
		switch a.Status {
		case "busy":
			busy++
		case "idle", "active":
			idle++
		}
	}
	st := store.Settings
	store.mu.Unlock()
	return map[string]interface{}{
		"waiting":     queue.depth(),
		"peak":        queue.peak,
		"accounts":    total,
		"busy":        busy,
		"idle":        idle,
		"enabled":     st.QueueEnabled,
		"timeoutSec":  st.QueueTimeoutSec,
		"inflight":    inflightRenders(),
		"maxInflight": renderBudget(),
	}
}
