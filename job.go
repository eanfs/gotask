package task

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eanfs/gotask/util"
)

var idG sync.Mutex
var taskIDCounter uint32
var sourceFilePathPrefix string

type ExistTaskError struct {
	Task ITask
}

func (e ExistTaskError) Error() string {
	return fmt.Sprintf("%v exist", e.Task.getKey())
}

func init() {
	if _, file, _, ok := runtime.Caller(0); ok {
		sourceFilePathPrefix = strings.TrimSuffix(file, "job.go")
	}
}

func GetNextTaskID() uint32 {
	idG.Lock()
	defer idG.Unlock()
	taskIDCounter++
	return taskIDCounter
}

// Job 任务容器，可以包含和管理多个子任务
type Job struct {
	Task
	children                    sync.Map
	descendantsDisposeListeners []func(ITask)
	descendantsStartListeners   []func(ITask)
	// blocked 需要跨 goroutine 访问:旧 run() 的 defer 与新 run() 可能短暂重叠
	// (waitChildrenDispose 会在旧循环仍存活时启动新循环),dashboard 也会并发读。
	blocked   ITask
	blockedMu sync.RWMutex
	eventLoop EventLoop
	Size      atomic.Int32
}

func (*Job) GetTaskType() TaskType {
	return TASK_TYPE_JOB
}

func (mt *Job) getJob() *Job {
	return mt
}

func (mt *Job) Blocked() ITask {
	return mt.getBlocked()
}

func (mt *Job) getBlocked() ITask {
	mt.blockedMu.RLock()
	defer mt.blockedMu.RUnlock()
	return mt.blocked
}

func (mt *Job) setBlocked(task ITask) {
	mt.blockedMu.Lock()
	mt.blocked = task
	mt.blockedMu.Unlock()
}

func (mt *Job) EventLoopRunning() bool {
	return mt.eventLoop.running.Load()
}

// SetEventLoopBufferSize sets the capacity for the job's event loop channel.
// Call before the job starts to ensure the new buffer size is used.
func (mt *Job) SetEventLoopBufferSize(size int) {
	mt.eventLoop.SetBufferSize(size)
}

func (mt *Job) waitChildrenDispose(stopReason error) {
	mt.eventLoop.active(mt)
	mt.children.Range(func(key, value any) bool {
		child := value.(ITask)
		child.Stop(stopReason)
		mt.SetDescription("waitChildDispose", child.GetTaskID())
		child.WaitStopped()
		mt.RemoveDescription("waitChildDispose")
		return true
	})
}

func (mt *Job) OnDescendantsDispose(listener func(ITask)) {
	mt.descendantsDisposeListeners = append(mt.descendantsDisposeListeners, listener)
}

func (mt *Job) onDescendantsDispose(descendants ITask) {
	for _, listener := range mt.descendantsDisposeListeners {
		listener(descendants)
	}
	if mt.parent != nil {
		mt.parent.onDescendantsDispose(descendants)
	}
}

func (mt *Job) onChildDispose(child ITask) {
	mt.onDescendantsDispose(child)
	child.dispose()
}

func (mt *Job) removeChild(child ITask) {
	value, loaded := mt.children.LoadAndDelete(child.getKey())
	if loaded {
		if value != child {
			panic("remove child")
		}
		remains := mt.Size.Add(-1)
		mt.Debug("remove child", "id", child.GetTaskID(), "remains", remains)
	}
}

func (mt *Job) OnDescendantsStart(listener func(ITask)) {
	mt.descendantsStartListeners = append(mt.descendantsStartListeners, listener)
}

func (mt *Job) onDescendantsStart(descendants ITask) {
	for _, listener := range mt.descendantsStartListeners {
		listener(descendants)
	}
	if mt.parent != nil {
		mt.parent.onDescendantsStart(descendants)
	}
}

func (mt *Job) onChildStart(child ITask) {
	mt.onDescendantsStart(child)
}

func (mt *Job) RangeSubTask(callback func(task ITask) bool) {
	mt.children.Range(func(key, value any) bool {
		callback(value.(ITask))
		return true
	})
}

func (mt *Job) AddDependTask(t ITask, opt ...any) (task *Task) {
	t.Using(mt)
	opt = append(opt, 1)
	return mt.AddTask(t, opt...)
}

func (mt *Job) initContext(task *Task, opt ...any) {
	callDepth := 2
	for _, o := range opt {
		switch v := o.(type) {
		case context.Context:
			task.parentCtx = v
		case Description:
			task.SetDescriptions(v)
		case RetryConfig:
			task.retry = v
		case *slog.Logger:
			task.Logger = v
		case int:
			callDepth += v
		}
	}
	_, file, line, ok := runtime.Caller(callDepth)
	if ok {
		task.StartReason = fmt.Sprintf("%s:%d", strings.TrimPrefix(file, sourceFilePathPrefix), line)
	}
	task.parent = mt
	if task.parentCtx == nil {
		task.parentCtx = mt.Context
	}
	task.level = mt.level + 1
	if task.ID == 0 {
		task.ID = GetNextTaskID()
	}
	task.Context, task.CancelCauseFunc = context.WithCancelCause(task.parentCtx)
	task.startup.Store(util.NewPromise(task.Context))
	task.shutdown.Store(util.NewPromise(context.Background()))
	if task.Logger == nil {
		task.Logger = mt.Logger
	}
}

func (mt *Job) AddTask(t ITask, opt ...any) (task *Task) {
	task = t.GetTask()
	task.handler = t
	mt.initContext(task, opt...)
	if mt.IsStopped() {
		if startup := task.startup.Load(); startup != nil {
			startup.Reject(mt.StopReason())
		}
		return
	}
	actual, loaded := mt.children.LoadOrStore(t.getKey(), t)
	if loaded {
		if startup := task.startup.Load(); startup != nil {
			startup.Reject(ExistTaskError{
				Task: actual.(ITask),
			})
		}
		return
	}
	var err error
	defer func() {
		if err != nil {
			mt.children.Delete(t.getKey())
			if startup := task.startup.Load(); startup != nil {
				startup.Reject(err)
			}
		}
	}()
	if err = mt.eventLoop.add(mt, t); err != nil {
		return
	}
	if mt.IsStopped() {
		err = mt.StopReason()
		return
	}
	remains := mt.Size.Add(1)
	mt.Debug("child added", "id", task.ID, "remains", remains)
	return
}

// Call 兼容旧签名:在事件循环上执行 callback,最多等待 DefaultCallTimeout。
// 失败(队列满/超时/Job 停止)只记录 Error,调用方无法感知;需要错误处理的
// 调用方请改用 CallContext。
func (mt *Job) Call(callback func()) {
	if err := mt.CallContext(context.Background(), callback); err != nil {
		mt.Error("event loop call failed", "error", err)
	}
}

// CallContext 在本 Job 的事件循环上串行执行 callback,并返回可观测的错误。
//
// 执行方式:
//   - Job 尚未启动任何子任务(Size<=0)或调用方就在本循环 goroutine 上时,
//     内联执行并返回 nil(与 v1.0.5 的重入语义一致)。
//   - 否则把 callback 投递到事件循环,等待其执行完成。
//
// 错误语义:
//   - ctx 已结束:返回 ctx.Err(),不投递 callback。
//   - 事件循环输入队列满:立即返回包装了 ErrTooManyChildren 的错误,不等待。
//   - 等待超时:调用方 deadline 与 DefaultCallTimeout 取较小者;调用方 deadline
//     触发返回 ctx.Err(),内部默认超时返回 ErrCallTimeout。
//   - Job 在回调执行前停止:返回 ErrCallAborted。
//
// 注意:超时/中止时 callback 可能稍后仍会在事件循环上执行。调用方应把错误
// 视为"未确认",通过该接口执行的变更必须保持幂等。
func (mt *Job) CallContext(ctx context.Context, callback func()) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, file, line, _ := runtime.Caller(1)
	caller := fmt.Sprintf("%s:%d", strings.TrimPrefix(file, sourceFilePathPrefix), line)
	if mt.Size.Load() <= 0 {
		mt.Debug("call immediately", "caller", caller)
		startTime := time.Now()
		callback()
		mt.Debug("call immediately done", "caller", caller, "elapsed", time.Since(startTime))
		return nil
	}
	// 重入保护:若调用方就是本事件循环 goroutine(例如在某个 task 的 Start()/Go()
	// 或另一个被 Call 的 callback 里又调了 Call),入队后等待会等本循环处理,
	// 而本循环正阻塞在这里 → 永久死锁。此时直接内联执行 —— 我们已在循环 goroutine 上,
	// 与"由循环处理这个 callback"语义等价(单 goroutine 串行)。
	if mt.eventLoop.onLoopGoroutine() {
		mt.Debug("call inline (reentrant)", "caller", caller)
		callback()
		return nil
	}
	callCtx := ctx
	var cancel context.CancelFunc
	ownTimeout := false
	callTimeout := DefaultCallTimeout()
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && callTimeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, callTimeout)
		ownTimeout = true
		defer cancel()
	}
	done := make(chan struct{})
	if err := mt.eventLoop.add(mt, func() {
		defer close(done)
		startTime := time.Now()
		mt.Debug("call", "caller", caller)
		callback()
		mt.Debug("call done", "caller", caller, "elapsed", time.Since(startTime))
	}); err != nil {
		depth, capacity := mt.eventLoop.queueLen()
		mt.Warn("event loop call rejected", "caller", caller, "error", err, "queueDepth", depth, "queueCapacity", capacity)
		return fmt.Errorf("call %s: %w", caller, err)
	}
	select {
	case <-done:
		return nil
	case <-callCtx.Done():
		// 回调与超时可能同时就绪,先非阻塞复查,避免把已完成的结果误报为超时。
		select {
		case <-done:
			return nil
		default:
		}
		if ownTimeout && errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			depth, capacity := mt.eventLoop.queueLen()
			mt.Warn("event loop call timed out", "caller", caller, "timeout", callTimeout, "queueDepth", depth, "queueCapacity", capacity)
			return fmt.Errorf("call %s: %w", caller, ErrCallTimeout)
		}
		return callCtx.Err()
	case <-mt.Done():
		select {
		case <-done:
			return nil
		default:
		}
		return fmt.Errorf("call %s: %w", caller, ErrCallAborted)
	}
}
