package task

import (
	"context"
	"errors"
	"testing"
	"time"
)

// blockingRunTask 用一个 Run() 阻塞父 Job 的事件循环，用来构造"循环忙"的场景。
// Run() 内联跑在循环 goroutine 上；blocked 期间入队的 Call 无法执行。
type blockingRunTask struct {
	Task
	entered chan struct{}
	release chan struct{}
}

func (t *blockingRunTask) Run() error {
	close(t.entered)
	<-t.release
	return ErrTaskComplete
}

// blockingStartTask 的 Start() 阻塞，用来验证 Task.stop 的 WaitStarted 有界。
type blockingStartTask struct {
	Task
	started chan struct{}
	release chan struct{}
}

func (t *blockingStartTask) Start() error {
	close(t.started)
	<-t.release
	return nil
}

func startJobWithBlockingRun(t *testing.T, bufferSize int) (*Job, *blockingRunTask) {
	t.Helper()
	var job Job
	if bufferSize > 0 {
		job.SetEventLoopBufferSize(bufferSize)
	}
	root.AddTask(&job)
	if err := job.WaitStarted(); err != nil {
		t.Fatalf("start job: %v", err)
	}
	blocker := &blockingRunTask{entered: make(chan struct{}), release: make(chan struct{})}
	job.AddTask(blocker)
	select {
	case <-blocker.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("blocking task did not enter Run")
	}
	t.Cleanup(func() { job.Stop(ErrTaskComplete) })
	return &job, blocker
}

func Test_CallContext_InlineWhenNoChildren(t *testing.T) {
	var job Job
	root.AddTask(&job)
	if err := job.WaitStarted(); err != nil {
		t.Fatalf("start job: %v", err)
	}
	defer job.Stop(ErrTaskComplete)

	called := false
	if err := job.CallContext(context.Background(), func() { called = true }); err != nil {
		t.Fatalf("CallContext: %v", err)
	}
	if !called {
		t.Fatal("callback was not executed inline")
	}
}

func Test_CallContext_PreCanceled(t *testing.T) {
	var job Job
	root.AddTask(&job)
	if err := job.WaitStarted(); err != nil {
		t.Fatalf("start job: %v", err)
	}
	defer job.Stop(ErrTaskComplete)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	err := job.CallContext(ctx, func() { called = true })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("CallContext error = %v, want context.Canceled", err)
	}
	if called {
		t.Fatal("callback must not run for a canceled context")
	}
}

type reentrantCallContextTask struct {
	Task
	job  *Job
	done chan struct{}
}

func (t *reentrantCallContextTask) Start() error {
	if err := t.job.CallContext(context.Background(), func() {}); err != nil {
		return err
	}
	close(t.done)
	return ErrTaskComplete
}

func Test_CallContext_ReentrantFromLoopGoroutine(t *testing.T) {
	var job Job
	root.AddTask(&job)
	if err := job.WaitStarted(); err != nil {
		t.Fatalf("start job: %v", err)
	}
	defer job.Stop(ErrTaskComplete)

	keep := &bgKeepTask{}
	job.AddTask(keep)
	if err := keep.WaitStarted(); err != nil {
		t.Fatalf("start keepalive task: %v", err)
	}

	done := make(chan struct{})
	job.AddTask(&reentrantCallContextTask{job: &job, done: done})
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("re-entrant CallContext deadlocked: callback never ran within 3s")
	}
}

func Test_CallContext_QueueFullReturnsErrTooManyChildren(t *testing.T) {
	job, blocker := startJobWithBlockingRun(t, 1)

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- job.CallContext(context.Background(), func() {})
	}()
	deadline := time.Now().Add(2 * time.Second)
	for len(job.eventLoop.getInput()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("first CallContext was not enqueued")
		}
		time.Sleep(time.Millisecond)
	}

	secondRan := false
	err := job.CallContext(context.Background(), func() { secondRan = true })
	if !errors.Is(err, ErrTooManyChildren) {
		t.Fatalf("second CallContext error = %v, want ErrTooManyChildren", err)
	}
	if secondRan {
		t.Fatal("callback must not run when the queue is full")
	}
	if len(job.eventLoop.getInput()) != 1 {
		t.Fatalf("queue length = %d, want 1", len(job.eventLoop.getInput()))
	}

	close(blocker.release)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first CallContext: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first CallContext did not complete after releasing the loop")
	}
}

func Test_CallContext_DefaultTimeout(t *testing.T) {
	old := DefaultCallTimeout()
	SetDefaultCallTimeout(50 * time.Millisecond)
	defer SetDefaultCallTimeout(old)

	job, blocker := startJobWithBlockingRun(t, 0)
	ran := make(chan struct{})
	err := job.CallContext(context.Background(), func() { close(ran) })
	if !errors.Is(err, ErrCallTimeout) {
		t.Fatalf("CallContext error = %v, want ErrCallTimeout", err)
	}

	// 超时的回调仍可能在此后执行：释放循环后它应当被执行。
	close(blocker.release)
	select {
	case <-ran:
	case <-time.After(2 * time.Second):
		t.Fatal("timed-out callback never ran after the loop was released")
	}
}

func Test_CallContext_CallerDeadlineWins(t *testing.T) {
	job, blocker := startJobWithBlockingRun(t, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := job.CallContext(ctx, func() {})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CallContext error = %v, want context.DeadlineExceeded", err)
	}
	close(blocker.release)
}

func Test_Call_LegacyIsBounded(t *testing.T) {
	old := DefaultCallTimeout()
	SetDefaultCallTimeout(50 * time.Millisecond)
	defer SetDefaultCallTimeout(old)

	job, blocker := startJobWithBlockingRun(t, 0)
	start := time.Now()
	job.Call(func() {})
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("legacy Call took %v, want bounded return", elapsed)
	}
	close(blocker.release)
}

func Test_Stop_WaitStartedBounded(t *testing.T) {
	old := StopWaitStartedTimeout()
	SetStopWaitStartedTimeout(100 * time.Millisecond)
	defer SetStopWaitStartedTimeout(old)

	var job Job
	root.AddTask(&job)
	if err := job.WaitStarted(); err != nil {
		t.Fatalf("start job: %v", err)
	}
	defer job.Stop(ErrTaskComplete)

	victim := &blockingStartTask{started: make(chan struct{}), release: make(chan struct{})}
	job.AddTask(victim)
	select {
	case <-victim.started:
	case <-time.After(2 * time.Second):
		t.Fatal("victim task did not enter Start")
	}

	start := time.Now()
	victim.Stop(ErrStopByUser)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Stop took %v, want bounded by StopWaitStartedTimeout", elapsed)
	}

	close(victim.release)
	// 等 victim 的启动/停止流程彻底结束，再让 defer 恢复全局超时值，
	// 避免后续用例在启动期间读到本次的 100ms。
	_ = victim.WaitStopped()
}
