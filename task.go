package task

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"reflect"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/eanfs/gotask/util"
)

const TraceLevel = slog.Level(-8)
const OwnerTypeKey = "ownerType"
const DefaultEventLoopBufferSize = 256

var (
	ErrAutoStop        = errors.New("auto stop")
	ErrRetryRunOut     = errors.New("retry out")
	ErrStopByUser      = errors.New("stop by user")
	ErrRestart         = errors.New("restart")
	ErrTaskComplete    = errors.New("complete")
	ErrTimeout         = errors.New("timeout")
	ErrExit            = errors.New("exit")
	ErrPanic           = errors.New("panic")
	ErrTooManyChildren = errors.New("too many children in job")
	ErrDisposed        = errors.New("disposed")

	// ErrCallTimeout 表示 Job.CallContext 在等待事件循环执行回调时超时。
	// 回调可能稍后仍会执行,调用方应把返回错误视为"未确认",操作需保持幂等。
	ErrCallTimeout = errors.New("event loop call timeout")
	// ErrCallAborted 表示等待回调期间所属 Job 已停止,回调未得到确认。
	ErrCallAborted = errors.New("event loop call aborted")
	// ErrWaitStartedTimeout 表示 Task.stop 等待 Start 完成超时(避免事件循环自等待)。
	ErrWaitStartedTimeout = errors.New("wait started timeout")
)

// 事件循环相关超时用原子变量保存:任务在后台 goroutine 中读取,调用方
// (含测试)可能随时调整。读写分别经 Get/Set 完成,避免 data race。
var (
	defaultCallTimeout     atomic.Int64
	stopWaitStartedTimeout atomic.Int64
)

func init() {
	defaultCallTimeout.Store(int64(5 * time.Second))
	stopWaitStartedTimeout.Store(int64(2 * time.Second))
}

// DefaultCallTimeout 返回 Job.CallContext/Call 等待事件循环执行回调的默认上限。
// 调用方自己的 deadline 更短时以调用方为准;回调超时后可能仍会执行。
func DefaultCallTimeout() time.Duration {
	return time.Duration(defaultCallTimeout.Load())
}

// SetDefaultCallTimeout 设置默认回调等待上限,仅影响之后的调用。d<=0 时忽略。
func SetDefaultCallTimeout(d time.Duration) {
	if d > 0 {
		defaultCallTimeout.Store(int64(d))
	}
}

// StopWaitStartedTimeout 返回 Task.stop 等待 Start() 返回的上限。超时说明 Start
// 可能被同一个事件循环阻塞,继续无界等待会造成自死锁,因此记录错误并跳过
// closeOnStop 清理。
func StopWaitStartedTimeout() time.Duration {
	return time.Duration(stopWaitStartedTimeout.Load())
}

// SetStopWaitStartedTimeout 设置停止时等待 Start 完成的上限,仅影响之后的停止。
// d<=0 时忽略。
func SetStopWaitStartedTimeout(d time.Duration) {
	if d > 0 {
		stopWaitStartedTimeout.Store(int64(d))
	}
}

const (
	TASK_STATE_INIT TaskState = iota
	TASK_STATE_STARTING
	TASK_STATE_STARTED
	TASK_STATE_RUNNING
	TASK_STATE_GOING
	TASK_STATE_DISPOSING
	TASK_STATE_DISPOSED
)

const (
	TASK_TYPE_TASK TaskType = iota
	TASK_TYPE_JOB
	TASK_TYPE_Work
	TASK_TYPE_CHANNEL
)

type (
	TaskState byte
	TaskType  byte
	ITask     interface {
		context.Context
		keepalive() bool
		GetParent() ITask
		GetTask() *Task
		GetTaskID() uint32
		GetSignal() any
		Stop(error)
		StopReason() error
		start() bool
		dispose()
		checkRetry(error) bool
		reset()
		IsStopped() bool
		GetTaskType() TaskType
		GetOwnerType() string
		GetDescriptions() map[string]string
		SetDescription(key string, value any)
		SetDescriptions(value Description)
		SetRetry(maxRetry int, retryInterval time.Duration)
		Using(resource ...any)
		OnStop(any)
		OnStart(func())
		OnDispose(func())
		GetState() TaskState
		GetLevel() byte
		WaitStopped() error
		WaitStarted() error
		getKey() any
	}
	IJob interface {
		ITask
		getJob() *Job
		AddTask(ITask, ...any) *Task
		RangeSubTask(func(yield ITask) bool)
		OnDescendantsDispose(func(ITask))
		OnDescendantsStart(func(ITask))
		Blocked() ITask
		EventLoopRunning() bool
		Call(func())
	}
	IChannelTask interface {
		ITask
		Tick(any)
	}
	TaskStarter interface {
		Start() error
	}
	TaskDisposal interface {
		Dispose()
	}
	TaskBlock interface {
		Run() error
	}
	TaskGo interface {
		Go() error
	}
	RetryConfig struct {
		MaxRetry         int
		RetryCount       int
		RetryInterval    time.Duration // Base interval for exponential backoff
		MaxRetryInterval time.Duration // Maximum interval (0 means no limit)
	}
	Description    = map[string]any
	TaskContextKey string
	Task           struct {
		ID          uint32
		StartTime   time.Time
		StartReason string
		Logger      *slog.Logger
		context.Context
		context.CancelCauseFunc
		handler                                    ITask
		retry                                      RetryConfig
		afterStartListeners, afterDisposeListeners []func()
		closeOnStop                                []any
		resources                                  []any
		stopOnce                                   sync.Once
		description                                sync.Map
		// startup/shutdown 用原子指针保存:reset() 会在重启时整体替换它们,
		// 其他 goroutine 的 WaitStarted/Stop 若直接读字段会与替换竞争。
		startup, shutdown atomic.Pointer[util.Promise]
		parent            *Job
		parentCtx         context.Context
		state             TaskState
		level             byte
	}
)

func FromPointer(pointer uintptr) *Task {
	return (*Task)(unsafe.Pointer(pointer))
}

func (*Task) keepalive() bool {
	return false
}

func (task *Task) GetState() TaskState {
	return task.state
}

func (task *Task) GetLevel() byte {
	return task.level
}

func (task *Task) GetParent() ITask {
	if task.parent != nil {
		return task.parent.handler
	}
	return nil
}

func (task *Task) SetRetry(maxRetry int, retryInterval time.Duration) {
	task.retry.MaxRetry = maxRetry
	task.retry.RetryInterval = retryInterval
}

// SetMaxRetryInterval sets the maximum retry interval for exponential backoff
// If set to 0, there is no maximum limit (default behavior)
func (task *Task) SetMaxRetryInterval(maxRetryInterval time.Duration) {
	task.retry.MaxRetryInterval = maxRetryInterval
}

func (task *Task) GetTaskID() uint32 {
	return task.ID
}

func (task *Task) GetOwnerType() string {
	if ownerType, ok := task.description.Load(OwnerTypeKey); ok {
		return ownerType.(string)
	}
	return strings.TrimSuffix(reflect.TypeOf(task.handler).Elem().Name(), "Task")
}

func (*Task) GetTaskType() TaskType {
	return TASK_TYPE_TASK
}

func (task *Task) GetTask() *Task {
	return task
}

func (task *Task) GetTaskPointer() uintptr {
	return uintptr(unsafe.Pointer(task))
}

func (task *Task) GetKey() uint32 {
	return task.ID
}

func (task *Task) getKey() any {
	return reflect.ValueOf(task.handler).MethodByName("GetKey").Call(nil)[0].Interface()
}

func (task *Task) WaitStarted() error {
	if startup := task.startup.Load(); startup != nil {
		return startup.Await()
	}
	return nil
}

func (task *Task) WaitStopped() (err error) {
	err = task.WaitStarted()
	if err != nil {
		return err
	}
	if shutdown := task.shutdown.Load(); shutdown != nil {
		return shutdown.Await()
	}
	return nil
}

// waitStartedBounded 等待 Start() 完成,最多等 timeout。
// 返回 nil 表示已启动;返回 Start 的拒绝原因表示启动失败;返回
// ErrWaitStartedTimeout 表示超时(Start 可能仍被事件循环阻塞)。
func (task *Task) waitStartedBounded(timeout time.Duration) error {
	startup := task.startup.Load()
	if startup == nil {
		return nil
	}
	select {
	case <-startup.Done():
		err := context.Cause(startup)
		if errors.Is(err, util.ErrResolve) {
			return nil
		}
		return err
	case <-time.After(timeout):
		return ErrWaitStartedTimeout
	}
}

func (task *Task) Trace(msg string, fields ...any) {
	if task.Logger == nil {
		slog.Default().Log(task.Context, TraceLevel, msg, fields...)
		return
	}
	task.Logger.Log(task.Context, TraceLevel, msg, fields...)
}

func (task *Task) IsStopped() bool {
	return task.Err() != nil
}

func (task *Task) StopReason() error {
	return context.Cause(task.Context)
}

func (task *Task) StopReasonIs(errs ...error) bool {
	stopReason := task.StopReason()
	for _, err := range errs {
		if errors.Is(err, stopReason) {
			return true
		}
	}
	return false
}

func (task *Task) Stop(err error) {
	if err == nil {
		task.Error("task stop with nil error", "taskId", task.ID, "taskType", task.GetTaskType(), "ownerType", task.GetOwnerType(), "parent", task.GetParent().GetOwnerType())
		panic("task stop with nil error")
	}
	_, file, line, _ := runtime.Caller(1)
	task.stopOnce.Do(func() {
		if task.CancelCauseFunc != nil {
			msg := "task cancel context"
			if startup := task.startup.Load(); startup != nil && startup.IsRejected() {
				msg = "task start failed"
			}
			task.Debug(msg, "caller", fmt.Sprintf("%s:%d", strings.TrimPrefix(file, sourceFilePathPrefix), line), "reason", err, "elapsed", time.Since(task.StartTime), "taskId", task.ID, "taskType", task.GetTaskType(), "ownerType", task.GetOwnerType())
			task.CancelCauseFunc(err)
		}
		task.stop()
	})
}

func (task *Task) stop() {
	// 有界等待 Start 完成。Start 可能正被同一个事件循环阻塞(例如拉流任务在
	// Start 里等待发布任务启动,而发布任务又要在该循环上 dispose),无界等待会
	// 让循环自锁死。超时后跳过 closeOnStop:此时 Start 可能仍在追加资源,读写
	// 该切片会产生竞争;这些资源由 dispose 的 resources 路径与上层回收兜底。
	if waitTimeout := StopWaitStartedTimeout(); waitTimeout > 0 {
		if err := task.waitStartedBounded(waitTimeout); errors.Is(err, ErrWaitStartedTimeout) {
			task.Error("task stop: wait started timed out, skip closeOnStop",
				"taskId", task.ID,
				"taskType", task.GetTaskType(),
				"ownerType", task.GetOwnerType(),
				"timeout", waitTimeout,
				"elapsed", time.Since(task.StartTime),
				"reason", task.StopReason())
			return
		}
	}
	task.Debug("task stop", "taskId", task.ID, "ownerType", task.GetOwnerType(), "closeOnStop", len(task.closeOnStop))
	for _, resource := range task.closeOnStop {
		switch v := resource.(type) {
		case func():
			v()
		case func() error:
			v()
		case ITask:
			v.Stop(task.StopReason())
		}
	}
	task.closeOnStop = task.closeOnStop[:0]
}

func (task *Task) OnStart(listener func()) {
	task.afterStartListeners = append(task.afterStartListeners, listener)
}

func (task *Task) OnDispose(listener func()) {
	task.afterDisposeListeners = append(task.afterDisposeListeners, listener)
}

func (task *Task) Using(resource ...any) {
	task.resources = append(task.resources, resource...)
}

func (task *Task) OnStop(resource any) {
	if t, ok := resource.(ITask); ok && t.GetTask() == task {
		panic("onStop resource is task itself")
	}
	task.closeOnStop = append(task.closeOnStop, resource)
}

func (task *Task) GetSignal() any {
	return task.Done()
}

func (task *Task) checkRetry(err error) bool {
	if errors.Is(err, ErrTaskComplete) || errors.Is(err, ErrExit) || errors.Is(err, ErrStopByUser) {
		return false
	}
	if task.parent.IsStopped() {
		return false
	}
	if task.retry.MaxRetry < 0 || task.retry.RetryCount < task.retry.MaxRetry {
		task.retry.RetryCount++
		task.SetDescription("retryCount", task.retry.RetryCount)
		if task.retry.MaxRetry < 0 {
			task.Warn(fmt.Sprintf("retry %d/∞", task.retry.RetryCount), "taskId", task.ID)
		} else {
			task.Warn(fmt.Sprintf("retry %d/%d", task.retry.RetryCount, task.retry.MaxRetry), "taskId", task.ID)
		}

		// Calculate exponential backoff delay: baseInterval * 2^(retryCount-1)
		retryDelay := task.retry.RetryInterval
		if task.retry.RetryCount > 1 {
			// Calculate 2^(retryCount-1) using bit shift for better performance
			exponent := task.retry.RetryCount - 1
			if exponent < 30 { // Avoid overflow for very large retry counts
				retryDelay = task.retry.RetryInterval * time.Duration(1<<exponent)
			} else {
				// For very large retry counts, use maximum allowed duration
				retryDelay = task.retry.RetryInterval * time.Duration(1<<30)
			}

			// Apply maximum delay limit if set
			if task.retry.MaxRetryInterval > 0 && retryDelay > task.retry.MaxRetryInterval {
				retryDelay = task.retry.MaxRetryInterval
			}
		}

		task.SetDescription("retryDelay", retryDelay.String())
		if delta := time.Since(task.StartTime); delta < retryDelay {
			time.Sleep(retryDelay - delta)
		}
		return true
	} else {
		if task.retry.MaxRetry > 0 {
			task.Warn(fmt.Sprintf("max retry %d failed", task.retry.MaxRetry))
			return false
		}
	}
	return errors.Is(err, ErrRestart)
}

func (task *Task) start() bool {
	var err error
	if !ThrowPanic {
		defer func() {
			if r := recover(); r != nil {
				err = errors.New(fmt.Sprint(r))
				task.Error("panic", "error", err, "stack", string(debug.Stack()))
			}
		}()
	}
	for {
		task.StartTime = time.Now()
		task.Debug("task start", "taskId", task.ID, "taskType", task.GetTaskType(), "ownerType", task.GetOwnerType(), "reason", task.StartReason)
		task.state = TASK_STATE_STARTING
		if v, ok := task.handler.(TaskStarter); ok {
			err = v.Start()
		}
		if err == nil {
			task.state = TASK_STATE_STARTED
			if startup := task.startup.Load(); startup != nil {
				startup.Fulfill(err)
			}
			for _, listener := range task.afterStartListeners {
				if task.IsStopped() {
					break
				}
				listener()
			}
			if task.IsStopped() {
				err = task.StopReason()
			} else {
				task.ResetRetryCount()
				if runHandler, ok := task.handler.(TaskBlock); ok {
					task.state = TASK_STATE_RUNNING
					task.Debug("task run", "taskId", task.ID, "taskType", task.GetTaskType(), "ownerType", task.GetOwnerType())
					err = runHandler.Run()
					if err == nil {
						err = ErrTaskComplete
					}
				}
			}
		}
		if err == nil {
			if goHandler, ok := task.handler.(TaskGo); ok {
				task.state = TASK_STATE_GOING
				task.Debug("task go", "taskId", task.ID, "taskType", task.GetTaskType(), "ownerType", task.GetOwnerType())
				go task.run(goHandler.Go)
			}
			return true
		} else {
			task.Stop(err)
			if task.parent != nil {
				task.parent.onChildDispose(task.handler)
			}
			if task.checkRetry(err) {
				task.reset()
			} else {
				return false
			}
		}
	}
}

func (task *Task) reset() {
	task.stopOnce = sync.Once{}
	task.Context, task.CancelCauseFunc = context.WithCancelCause(task.parentCtx)
	task.shutdown.Store(util.NewPromise(context.Background()))
	task.startup.Store(util.NewPromise(task.Context))
}

func (task *Task) GetDescriptions() map[string]string {
	return maps.Collect(func(yield func(key, value string) bool) {
		task.description.Range(func(key, value any) bool {
			return yield(key.(string), fmt.Sprintf("%+v", value))
		})
	})
}

func (task *Task) GetDescription(key string) (any, bool) {
	return task.description.Load(key)
}

func (task *Task) SetDescription(key string, value any) {
	task.description.Store(key, value)
}

func (task *Task) RemoveDescription(key string) {
	task.description.Delete(key)
}

func (task *Task) SetDescriptions(value Description) {
	for k, v := range value {
		task.description.Store(k, v)
	}
}

func (task *Task) dispose() {
	taskType, ownerType := task.handler.GetTaskType(), task.GetOwnerType()
	if task.state < TASK_STATE_STARTED {
		task.Debug("task dispose canceled", "taskId", task.ID, "taskType", taskType, "ownerType", ownerType, "state", task.state)
		return
	}
	reason := task.StopReason()
	task.state = TASK_STATE_DISPOSING
	yargs := []any{"reason", reason, "taskId", task.ID, "taskType", taskType, "ownerType", ownerType}
	task.Debug("task dispose", yargs...)
	defer task.Debug("task disposed", yargs...)
	if job, ok := task.handler.(IJob); ok {
		mt := job.getJob()
		task.SetDescription("disposeProcess", "wait children")
		mt.waitChildrenDispose(reason)
	}
	task.SetDescription("disposeProcess", "self")
	if v, ok := task.handler.(TaskDisposal); ok {
		v.Dispose()
	}
	task.SetDescription("disposeProcess", "resources")
	task.stopOnce.Do(task.stop)
	for _, resource := range task.resources {
		switch v := resource.(type) {
		case func():
			v()
		case ITask:
			v.Stop(task.StopReason())
		case util.Recyclable:
			v.Recycle()
		case io.Closer:
			v.Close()
		}
	}
	task.resources = task.resources[:0]
	for i, listener := range task.afterDisposeListeners {
		task.SetDescription("disposeProcess", fmt.Sprintf("a:%d/%d", i, len(task.afterDisposeListeners)))
		listener()
	}
	task.SetDescription("disposeProcess", "done")
	task.state = TASK_STATE_DISPOSED
	if shutdown := task.shutdown.Load(); shutdown != nil {
		shutdown.Fulfill(reason)
	}
}

func (task *Task) ResetRetryCount() {
	task.retry.RetryCount = 0
}

func (task *Task) GetRetryCount() int {
	return task.retry.RetryCount
}

func (task *Task) GetMaxRetry() int {
	return task.retry.MaxRetry
}

func (task *Task) run(handler func() error) {
	var err error
	defer func() {
		if !ThrowPanic {
			if r := recover(); r != nil {
				err = errors.New(fmt.Sprint(r))
				task.Error("panic", "error", err, "stack", string(debug.Stack()))
			}
		}
		if err == nil {
			task.Stop(ErrTaskComplete)
		} else {
			task.Stop(err)
		}
	}()
	err = handler()
}

func (task *Task) Debug(msg string, args ...any) {
	if task.Logger == nil {
		slog.Default().Debug(msg, args...)
		return
	}
	task.Logger.Debug(msg, args...)
}

func (task *Task) Info(msg string, args ...any) {
	if task.Logger == nil {
		slog.Default().Info(msg, args...)
		return
	}
	task.Logger.Info(msg, args...)
}

func (task *Task) Warn(msg string, args ...any) {
	if task.Logger == nil {
		slog.Default().Warn(msg, args...)
		return
	}
	task.Logger.Warn(msg, args...)
}

func (task *Task) Error(msg string, args ...any) {
	if task.Logger == nil {
		slog.Default().Error(msg, args...)
		return
	}
	task.Logger.Error(msg, args...)
}

func (task *Task) TraceEnabled() bool {
	return task.Logger.Enabled(task.Context, TraceLevel)
}

func (task *Task) RunTask(t ITask, opt ...any) (err error) {
	tt := t.GetTask()
	tt.handler = t
	mt := task.parent
	if job, ok := task.handler.(IJob); ok {
		mt = job.getJob()
	}
	mt.initContext(tt, opt...)
	if mt.IsStopped() {
		err = mt.StopReason()
		if startup := task.startup.Load(); startup != nil {
			startup.Reject(err)
		}
		return
	}
	task.OnStop(t)
	started := tt.start()
	<-tt.Done()
	if started {
		tt.dispose()
	}
	return tt.StopReason()
}
