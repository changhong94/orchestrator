package orch

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/launcher"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
)

type runPool struct {
	prepareConcurrency int // zero retains unbounded preparation; counts until runner ready
	preparedRestore    bool
	preparedVM         bool
	name               string
	resourcePool       string
	capacity           *int
	priority           int
	reserved           int // guarded by runIndex.mu; includes assignments not yet enqueued
	runs               *runIndex
	kind               string
	size               int
	waitTimeout        time.Duration
	runRoot            string
	lc                 launcher.Launcher
	unitName           func(string) string
	log                *slog.Logger

	consumeCh       chan *runConsumeReq
	waitCh          chan *runWaitReq
	startDoneCh     chan runStartDone
	controlCh       chan runControlReq
	consumeCancelCh chan *runConsumeReq
	waitCancelCh    chan *runWaitReq
	retireCh        chan *runRetireReq
	done            chan struct{}
}

type runConsumeReq struct {
	taskID       string
	ctx          context.Context
	commit       func(runID string) error
	createTask   func(runID string) (string, error)
	sessionFence func(runID string) (bool, func())
	reservation  *runReservation
	resp         chan runConsumeResp
	stopCancel   func() bool
	// startAttempts is the finite wave of already in-flight or demand-created
	// units that may satisfy this request. Replacements created after a failed
	// wave can still win the race and become idle, but they do not extend the
	// request forever when systemd cannot start any builder unit.
	startAttempts map[string]struct{}
	lastStartErr  error
}

type runConsumeResp struct {
	runID string
	err   error
}

type runWaitReq struct {
	runID      string
	ctx        context.Context
	resp       chan runWaitResp
	stopCancel func() bool
}

type runWaitResp struct {
	taskID string
	ok     bool
	err    error
}

type runStartDone struct {
	runID string
	err   error
}

type runControlReq struct {
	op    string
	runID string
}

type runRetireReq struct {
	runID string
	ctx   context.Context
	fence func(context.Context) (bool, error)
	resp  chan runRetireResp
}

type runRetireResp struct {
	unit    string
	retired bool
	err     error
}

type idleRun struct {
	runID string
	req   *runWaitReq
}

func newRunPool(kind string, size int, waitTimeout time.Duration, runRoot string, lc launcher.Launcher, unitName func(string) string, log *slog.Logger) *runPool {
	return &runPool{
		name: logicalPoolKind(kind) + "-0", resourcePool: "default",
		kind: kind, size: size, waitTimeout: waitTimeout, runRoot: runRoot, lc: lc, unitName: unitName, log: log,
		consumeCh:       make(chan *runConsumeReq),
		waitCh:          make(chan *runWaitReq),
		startDoneCh:     make(chan runStartDone),
		controlCh:       make(chan runControlReq),
		consumeCancelCh: make(chan *runConsumeReq, 128),
		waitCancelCh:    make(chan *runWaitReq, 128),
		retireCh:        make(chan *runRetireReq),
		done:            make(chan struct{}),
	}
}

func (p *runPool) runPidFile(runID string) string {
	return nodepath.RunnerPID(p.runRoot, runID)
}

func (p *runPool) Start(ctx context.Context) error {
	if err := os.MkdirAll(nodepath.RunnerRoot(p.runRoot), 0o700); err != nil {
		return fmt.Errorf("run pool: create pidfile directory: %w", err)
	}
	go p.controlLoop(ctx)
	go p.loop(ctx)
	return nil
}

func (p *runPool) Assign(ctx context.Context, taskID string, commit func(runID string) error) (string, error) {
	return p.AssignWithFence(ctx, taskID, nil, commit)
}

func (p *runPool) AssignWithFence(ctx context.Context, taskID string, sessionFence func(runID string) (bool, func()), commit func(runID string) error) (string, error) {
	return p.assignWithReservation(ctx, taskID, sessionFence, commit, nil)
}

func (p *runPool) assignWithReservation(ctx context.Context, taskID string, sessionFence func(runID string) (bool, func()), commit func(runID string) error, reservation *runReservation) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	req := &runConsumeReq{taskID: taskID, ctx: ctx, commit: commit, sessionFence: sessionFence, reservation: reservation, resp: make(chan runConsumeResp, 1)}
	select {
	case p.consumeCh <- req:
	case <-ctx.Done():
		return "", ctx.Err()
	case <-p.done:
		return "", fmt.Errorf("run pool: stopped")
	}
	// Once enqueued, the pool loop is the sole arbiter. In particular, caller
	// cancellation cannot turn a successfully committed handoff into an error.
	res := <-req.resp
	return res.runID, res.err
}

// AssignNew lets a prepared VM's immutable run identity participate in task
// creation. The callback durably creates/adopts the task before the runner sees
// its assignment. Failure quarantines the selected runner just like BindRunner;
// no partially adopted VM can return to the idle pool.
func (p *runPool) AssignNew(ctx context.Context, fence func(string) (bool, func()), create func(string) (string, error)) (string, string, error) {
	return p.assignNewWithReservation(ctx, fence, create, nil)
}

func (p *runPool) assignNewWithReservation(ctx context.Context, fence func(string) (bool, func()), create func(string) (string, error), reservation *runReservation) (string, string, error) {
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	if create == nil {
		return "", "", fmt.Errorf("run pool: task creator required")
	}
	req := &runConsumeReq{ctx: ctx, createTask: create, sessionFence: fence, reservation: reservation, resp: make(chan runConsumeResp, 1)}
	select {
	case p.consumeCh <- req:
	case <-ctx.Done():
		return "", "", ctx.Err()
	case <-p.done:
		return "", "", fmt.Errorf("run pool: stopped")
	}
	// The actor's response is the linearization point, including cancellation.
	res := <-req.resp
	return req.taskID, res.runID, res.err
}

func (p *runPool) WaitAssignment(ctx context.Context, runID string) (string, bool, error) {
	poolStage(runID, "wait_handler", time.Now())
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	req := &runWaitReq{runID: runID, ctx: ctx, resp: make(chan runWaitResp, 1)}
	select {
	case p.waitCh <- req:
	case <-ctx.Done():
		return "", false, ctx.Err()
	case <-p.done:
		return "", false, fmt.Errorf("run pool: stopped")
	}
	res := <-req.resp
	return res.taskID, res.ok, res.err
}

func (p *runPool) RetireUnassigned(ctx context.Context, runID string, fence func(context.Context) (bool, error)) (string, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	req := &runRetireReq{runID: runID, ctx: ctx, fence: fence, resp: make(chan runRetireResp, 1)}
	select {
	case p.retireCh <- req:
	case <-ctx.Done():
		return "", false, ctx.Err()
	case <-p.done:
		return "", false, fmt.Errorf("run pool: stopped")
	}
	res := <-req.resp
	return res.unit, res.retired, res.err
}

func (p *runPool) loop(ctx context.Context) {
	defer close(p.done)
	defer p.runs.forgetWaiting(p)
	type startingRun struct {
		started time.Time
	}
	starting := map[string]startingRun{}
	var idle []idleRun
	var pending []*runConsumeReq
	var startControls, stopControls []runControlReq
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	queueControl := func(req runControlReq) {
		if req.op == "stop" {
			// Retired, unassigned runs cannot receive another task. Unit control
			// retains its exact name independently of this routing index.
			p.runs.markState(req.runID, "stopping")
			stopControls = append(stopControls, req)
			return
		}
		// A ready control worker can start the durably registered VM while
		// the actor processes other requests. Never jump queued stops or
		// starts, block the actor, or start a timeout before dispatch.
		if p.preparedVM && p.prepareConcurrency > 1 && len(stopControls) == 0 && len(startControls) == 0 {
			select {
			case p.controlCh <- req:
				starting[req.runID] = startingRun{started: time.Now()}
				poolStage(req.runID, "control_sent_start", time.Now())
				return
			default:
			}
		}
		startControls = append(startControls, req)
	}
	replyConsume := func(req *runConsumeReq, resp runConsumeResp) {
		if req.stopCancel != nil {
			req.stopCancel()
		}
		req.resp <- resp
	}
	replyWait := func(req *runWaitReq, resp runWaitResp) {
		if req.stopCancel != nil {
			req.stopCancel()
		}
		req.resp <- resp
	}
	replyRetire := func(req *runRetireReq, resp runRetireResp) {
		req.resp <- resp
	}

	// A sustained burst needs continuous replenishment, but not a second
	// full complement of idle VMs while the first is still active. This
	// never evicts a runner. A quiet tick restores the configured reserve.
	var lastDemand time.Time
	burstReserve := p.size
	if p.preparedVM && p.prepareConcurrency > 1 && os.Getenv("KUASAR_BURST_RESERVE") == "1" {
		burstReserve = min(p.size, p.prepareConcurrency)
		// Keep the sustained reserve independent of preparation fanout.
		// Only the refill target changes. Never raise the concurrent start limit.
		if os.Getenv("KUASAR_SECOND_WAVE") == "1" {
			burstReserve = min(p.size, 28)
		}
	}
	// One FIFO writer per prepared pool. A pending ID only reserves a
	// preparation permit. It cannot start, register a session or be assigned.
	var registrations chan string
	var registered chan runStartDone
	registering := make(map[string]bool)
	if p.preparedVM && p.prepareConcurrency > 1 && os.Getenv("KUASAR_REG_PIPE") == "1" {
		registrations = make(chan string, p.prepareConcurrency)
		registered = make(chan runStartDone, p.prepareConcurrency)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for id := range registrations {
				if ctx.Err() != nil {
					return
				}
				err := p.runs.register(id, p)
				registered <- runStartDone{runID: id, err: err}
			}
		}()
		// At most prepareConcurrency results can be outstanding. Join the
		// writer before forgetWaiting so it cannot publish after shutdown.
		defer func() { close(registrations); <-done }()
	}
	ensure := func() []string {
		target := p.size
		if burstReserve < p.size && time.Since(lastDemand) < 200*time.Millisecond {
			target = burstReserve
		}
		need := target + len(pending) - len(idle) - len(starting)
		if p.prepareConcurrency > 0 {
			need = min(need, p.prepareConcurrency-len(starting))
		}
		created := make([]string, 0, max(need, 0))
		for ; need > 0; need-- {
			runID, err := newRunID(p.kind)
			if err != nil {
				p.log.Error("run pool: new run id", "kind", p.kind, "err", err)
				return created
			}
			if registrations != nil {
				starting[runID] = startingRun{}
				registering[runID] = true
				created = append(created, runID)
				registrations <- runID
				continue
			}
			if err := p.runs.register(runID, p); err != nil {
				break
			} // before StartUnit
			starting[runID] = startingRun{}
			created = append(created, runID)
			queueControl(runControlReq{op: "start", runID: runID})
		}
		return created
	}
	addStartAttempts := func(reqs []*runConsumeReq, runIDs []string) {
		for _, req := range reqs {
			if req.startAttempts == nil {
				continue
			}
			for _, runID := range runIDs {
				req.startAttempts[runID] = struct{}{}
			}
		}
	}
	initializeStartAttempts := func(req *runConsumeReq) {
		req.startAttempts = make(map[string]struct{}, len(starting))
		for runID := range starting {
			req.startAttempts[runID] = struct{}{}
		}
		if len(req.startAttempts) == 0 {
			req.lastStartErr = fmt.Errorf("run pool: no unit start attempt available")
		}
	}
	removeStartAttempt := func(runID string, startErr error) {
		for _, req := range pending {
			if req.startAttempts == nil {
				continue
			}
			if _, tracked := req.startAttempts[runID]; !tracked {
				continue
			}
			delete(req.startAttempts, runID)
			if startErr != nil {
				req.lastStartErr = startErr
			}
		}
	}
	failExhausted := func() {
		for i := len(pending) - 1; i >= 0; i-- {
			req := pending[i]
			if req.startAttempts == nil || len(req.startAttempts) != 0 {
				continue
			}
			err := req.lastStartErr
			if err == nil {
				err = fmt.Errorf("run pool: all unit start attempts exited before assignment")
			}
			pending = slices.Delete(pending, i, i+1)
			replyConsume(req, runConsumeResp{err: err})
		}
	}

	prune := func() {
		now := time.Now()
		for runID, st := range starting {
			if st.started.IsZero() || now.Sub(st.started) <= p.waitTimeout {
				continue
			}
			delete(starting, runID)
			p.log.Warn("run pool: wait assignment timeout", "kind", p.kind, "run_id", runID)
			removeStartAttempt(runID, fmt.Errorf("run pool: run %s exceeded wait timeout", runID))
			queueControl(runControlReq{op: "stop", runID: runID})
		}
		failExhausted()
		idle = slices.DeleteFunc(idle, func(w idleRun) bool {
			if w.req.ctx.Err() == nil {
				return false
			}
			replyWait(w.req, runWaitResp{err: w.req.ctx.Err()})
			queueControl(runControlReq{op: "stop", runID: w.runID})
			return true
		})
		pending = slices.DeleteFunc(pending, func(req *runConsumeReq) bool {
			if req.ctx.Err() == nil {
				return false
			}
			replyConsume(req, runConsumeResp{err: req.ctx.Err()})
			return true
		})
	}

	// Bound the number of claims in transit. Each worker owns exactly one
	// waiter and consumer removed from the actor queues. Its session fence
	// covers both the transaction and publication. Join before forgetting runs.
	var commits chan string
	inFlight := 0
	if p.preparedVM && p.prepareConcurrency > 1 && os.Getenv("KUASAR_ASYNC_CLAIM") == "1" {
		commits = make(chan string, 4)
	}
	defer func() {
		for ; inFlight > 0; inFlight-- {
			<-commits
		}
	}()
	assign := func() {
		for len(idle) > 0 && len(pending) > 0 {
			w := idle[0]
			idle = idle[1:]
			if w.req.ctx.Err() != nil {
				replyWait(w.req, runWaitResp{err: w.req.ctx.Err()})
				queueControl(runControlReq{op: "stop", runID: w.runID})
				continue
			}
			var req *runConsumeReq
			for len(pending) > 0 {
				req = pending[0]
				pending = pending[1:]
				if req.ctx.Err() == nil {
					break
				}
				replyConsume(req, runConsumeResp{err: req.ctx.Err()})
				req = nil
			}
			if req == nil {
				idle = append([]idleRun{w}, idle...)
				return
			}
			if err := req.ctx.Err(); err != nil {
				replyConsume(req, runConsumeResp{err: err})
				idle = append([]idleRun{w}, idle...)
				continue
			}
			releaseSessionFence := func() {}
			if req.sessionFence != nil {
				active, release := req.sessionFence(w.runID)
				if release != nil {
					releaseSessionFence = release
				}
				if !active {
					err := fmt.Errorf("run pool: run %s has no active run session", w.runID)
					replyWait(w.req, runWaitResp{err: err})
					queueControl(runControlReq{op: "stop", runID: w.runID})
					releaseSessionFence()
					pending = append([]*runConsumeReq{req}, pending...)
					addStartAttempts(pending, ensure())
					continue
				}
			}
			claim := func() string {
				var commitErr error
				if req.createTask != nil {
					req.taskID, commitErr = req.createTask(w.runID)
					if commitErr == nil && req.taskID == "" {
						commitErr = fmt.Errorf("run pool: creator returned empty task identity")
					}
				} else {
					commitErr = req.commit(w.runID)
				}
				if err := commitErr; err != nil {
					releaseSessionFence()
					replyConsume(req, runConsumeResp{err: err})
					// A failed commit may already have persisted execution identity.
					// Fence this unit before releasing its slot; never lend it again.
					replyWait(w.req, runWaitResp{err: err})
					return w.runID
				}
				p.runs.assigned(w.runID, req.reservation)
				replyWait(w.req, runWaitResp{taskID: req.taskID, ok: true})
				replyConsume(req, runConsumeResp{runID: w.runID})
				releaseSessionFence()
				return ""
			}
			if commits != nil && req.createTask != nil && inFlight < cap(commits) {
				inFlight++
				go func() { commits <- claim() }()
			} else if failed := claim(); failed != "" {
				queueControl(runControlReq{op: "stop", runID: failed})
			}
		}
	}

	trimIdle := func() {
		for len(idle) > p.size {
			w := idle[len(idle)-1]
			idle = idle[:len(idle)-1]
			replyWait(w.req, runWaitResp{err: fmt.Errorf("run pool: idle capacity retired")})
			queueControl(runControlReq{op: "stop", runID: w.runID})
		}
	}

	ensure()
	for {
		for len(startControls) > 0 {
			if _, ok := starting[startControls[0].runID]; ok {
				break
			}
			startControls = startControls[1:]
		}
		var controlOut chan runControlReq
		var control runControlReq
		controlIsStop := false
		switch {
		case len(stopControls) > 0:
			controlOut, control, controlIsStop = p.controlCh, stopControls[0], true
		case len(startControls) > 0:
			controlOut, control = p.controlCh, startControls[0]
		}
		select {
		case <-ctx.Done():
			for _, w := range idle {
				replyWait(w.req, runWaitResp{err: ctx.Err()})
			}
			for _, req := range pending {
				replyConsume(req, runConsumeResp{err: ctx.Err()})
			}
			return
		case result := <-registered:
			delete(registering, result.runID)
			if result.err != nil {
				delete(starting, result.runID)
				removeStartAttempt(result.runID, result.err)
				failExhausted()
				continue
			}
			if ctx.Err() == nil {
				queueControl(runControlReq{op: "start", runID: result.runID})
			}
		case failed := <-commits:
			inFlight--
			if failed != "" {
				queueControl(runControlReq{op: "stop", runID: failed})
			}
		case controlOut <- control:
			poolStage(control.runID, "control_sent_"+control.op, time.Now())
			if controlIsStop {
				stopControls = stopControls[1:]
				continue
			}
			startControls = startControls[1:]
			if st, ok := starting[control.runID]; ok && st.started.IsZero() {
				st.started = time.Now()
				starting[control.runID] = st
			}
		case req := <-p.consumeCh:
			req.stopCancel = context.AfterFunc(req.ctx, func() {
				select {
				case p.consumeCancelCh <- req:
				case <-p.done:
				}
			})
			if req.ctx.Err() != nil {
				replyConsume(req, runConsumeResp{err: req.ctx.Err()})
				continue
			}
			pending = append(pending, req)
			if burstReserve < p.size {
				lastDemand = time.Now()
			}
			assign()
			trimIdle()
			created := ensure()
			// Existing requests may use starts created by newly arrived demand,
			// while this request takes one finite snapshot of the resulting wave.
			addStartAttempts(pending, created)
			if slices.Contains(pending, req) {
				initializeStartAttempts(req)
				failExhausted()
			}
		case req := <-p.waitCh:
			poolStage(req.runID, "wait_actor", time.Now())
			req.stopCancel = context.AfterFunc(req.ctx, func() {
				select {
				case p.waitCancelCh <- req:
				case <-p.done:
				}
			})
			st, ok := starting[req.runID]
			if !ok || registering[req.runID] {
				replyWait(req, runWaitResp{ok: false, err: fmt.Errorf("run %s is not starting", req.runID)})
				continue
			}
			if !st.started.IsZero() && time.Since(st.started) > p.waitTimeout {
				delete(starting, req.runID)
				replyWait(req, runWaitResp{err: fmt.Errorf("run %s exceeded wait timeout", req.runID)})
				removeStartAttempt(req.runID, fmt.Errorf("run pool: run %s exceeded wait timeout", req.runID))
				failExhausted()
				queueControl(runControlReq{op: "stop", runID: req.runID})
				ensure()
				continue
			}
			delete(starting, req.runID)
			if req.ctx.Err() != nil {
				replyWait(req, runWaitResp{err: req.ctx.Err()})
				removeStartAttempt(req.runID, req.ctx.Err())
				failExhausted()
				queueControl(runControlReq{op: "stop", runID: req.runID})
				ensure()
				continue
			}
			idle = append(idle, idleRun{runID: req.runID, req: req})
			p.runs.markState(req.runID, "idle")
			poolStage(req.runID, "idle_published", time.Now())
			assign()
			// Give the ready worker to the oldest request before retiring this
			// start from the finite waves of all remaining requests.
			removeStartAttempt(req.runID, nil)
			if p.prepareConcurrency > 0 {
				// A successful limited wave makes progress; queued consumers may
				// use the next wave. Failed waves retain finite failure handling.
				addStartAttempts(pending, ensure())
			}
			failExhausted()
			trimIdle()
			ensure()
		case req := <-p.retireCh:
			if err := req.ctx.Err(); err != nil {
				replyRetire(req, runRetireResp{err: err})
				continue
			}
			idx := -1
			for i, waiting := range idle {
				if waiting.runID == req.runID {
					idx = i
					break
				}
			}
			if idx < 0 {
				replyRetire(req, runRetireResp{})
				continue
			}
			if req.fence != nil {
				ok, err := req.fence(req.ctx)
				if err != nil || !ok {
					replyRetire(req, runRetireResp{err: err})
					continue
				}
			}
			w := idle[idx]
			idle = slices.Delete(idle, idx, idx+1)
			replyWait(w.req, runWaitResp{err: fmt.Errorf("run pool: idle session disconnected")})
			queueControl(runControlReq{op: "stop", runID: w.runID})
			replyRetire(req, runRetireResp{unit: p.unitName(w.runID), retired: true})
			ensure()
		case req := <-p.consumeCancelCh:
			for i, pendingReq := range pending {
				if pendingReq != req {
					continue
				}
				pending = slices.Delete(pending, i, i+1)
				replyConsume(req, runConsumeResp{err: req.ctx.Err()})
				break
			}
			trimIdle()
			ensure()
		case req := <-p.waitCancelCh:
			for i, waiting := range idle {
				if waiting.req != req {
					continue
				}
				idle = slices.Delete(idle, i, i+1)
				replyWait(req, runWaitResp{err: req.ctx.Err()})
				queueControl(runControlReq{op: "stop", runID: waiting.runID})
				break
			}
			ensure()
		case done := <-p.startDoneCh:
			st, ok := starting[done.runID]
			if !ok {
				continue
			}
			if done.err != nil {
				delete(starting, done.runID)
				p.log.Warn("run pool: start failed", "kind", p.kind, "run_id", done.runID, "err", done.err)
				startErr := fmt.Errorf("run pool: start %s: %w", p.unitName(done.runID), done.err)
				removeStartAttempt(done.runID, startErr)
				failExhausted()
				queueControl(runControlReq{op: "stop", runID: done.runID})
				// Keep replenishing the configured pool for future requests, but
				// do not add replacements to an existing request's finite wave.
				ensure()
			} else {
				if st.started.IsZero() {
					st.started = time.Now()
				}
				starting[done.runID] = st
			}
		case <-tick.C:
			prune()
			assign()
			trimIdle()
			ensure()
		}
	}
}

func (p *runPool) controlLoop(ctx context.Context) {
	// Preparation is bounded until readiness by loop; also bound outstanding
	// systemd jobs. Different durable run identities may start concurrently,
	// but a Stop for one identity must follow settlement of its Start job.
	starts := make(map[string]chan struct{})
	finished := make(chan string, max(1, p.prepareConcurrency))
	permits := make(chan struct{}, max(1, p.prepareConcurrency))
	var workers sync.WaitGroup
	defer workers.Wait()

	type retry struct {
		next  time.Time
		delay time.Duration
	}
	stopping := map[string]retry{}
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	stop := func(runID string) {
		if settled := starts[runID]; settled != nil {
			select {
			case <-settled:
			case <-ctx.Done():
				return
			}
		}
		unit := p.unitName(runID)
		stopCtx, cancel := context.WithTimeout(ctx, p.waitTimeout)
		err := p.lc.Stop(stopCtx, unit)
		cancel()
		if err == nil {
			err = p.runs.forget(runID)
		}
		if err == nil {
			delete(stopping, runID)
			_ = p.lc.ResetFailed(ctx, unit)
			return
		}
		delay := min(max(stopping[runID].delay*2, 200*time.Millisecond), 5*time.Second)
		stopping[runID] = retry{time.Now().Add(delay), delay}
		p.log.Warn("run pool: retirement failed; retaining capacity for retry", "unit", unit, "err", err)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case runID := <-finished:
			delete(starts, runID)
		case now := <-tick.C:
			p.runs.retryRetired(p, now)
			for runID, retry := range stopping {
				if !now.Before(retry.next) {
					stop(runID)
					break
				}
			}
		case req := <-p.controlCh:
			unit := p.unitName(req.runID)
			switch req.op {
			case "start":
				if _, exists := starts[req.runID]; exists {
					continue
				}
				settled := make(chan struct{})
				starts[req.runID] = settled
				launch := func() {
					startCtx, cancel := context.WithTimeout(ctx, p.waitTimeout)
					startTrace := time.Now()
					poolStage(req.runID, "start_enter", startTrace)
					err := p.lc.Start(startCtx, unit)
					cancel()
					if os.Getenv("KUASAR_POOL_TRACE") == "1" {
						fmt.Fprintf(os.Stderr, "POOL_STAGE kind=control run=%s stage=start_job us=%d end_ns=%d\n", req.runID, time.Since(startTrace).Microseconds(), time.Now().UnixNano())
					}
					close(settled)
					if p.prepareConcurrency > 1 {
						<-permits
					}
					select {
					case p.startDoneCh <- runStartDone{runID: req.runID, err: err}:
					case <-ctx.Done():
						return
					}
					if p.prepareConcurrency > 1 {
						select {
						case finished <- req.runID:
						case <-ctx.Done():
						}
					} else {
						delete(starts, req.runID)
					}
				}
				if p.prepareConcurrency <= 1 {
					launch()
				} else {
					select {
					case permits <- struct{}{}:
					case <-ctx.Done():
						return
					}
					workers.Add(1)
					go func() { defer workers.Done(); launch() }()
				}
			case "stop":
				stop(req.runID)
			default:
				p.log.Warn("run pool: unknown unit op", "kind", p.kind, "op", req.op, "run_id", req.runID)
			}
		}
	}
}

// poolStage is opt-in timing only; no readiness or persistence decisions depend on it.
func poolStage(runID, stage string, start time.Time) {
	if os.Getenv("KUASAR_POOL_TRACE") == "1" {
		now := time.Now()
		fmt.Fprintf(os.Stderr, "POOL_STAGE kind=actor run=%s stage=%s us=%d end_ns=%d\n", runID, stage, now.Sub(start).Microseconds(), now.UnixNano())
	}
}
