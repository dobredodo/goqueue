package goqueue

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var Log = struct {
	Info  func(string, ...any)
	Error func(string, ...any)
}{
	Info:  func(s string, a ...any) { fmt.Printf("INFO: "+s+"\n", a...) },
	Error: func(s string, a ...any) { fmt.Printf("ERROR: "+s+"\n", a...) },
}

var ErrQueueStopped = errors.New("goqueue: queue stopped")

type Job struct {
	Name   string
	Action func(ctx context.Context) error
}

type Queue struct {
	name      string
	jobs      chan Job
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func New(name string, buffer int) *Queue {
	ctx, cancel := context.WithCancel(context.Background())
	return &Queue{
		name:   name,
		jobs:   make(chan Job, buffer),
		ctx:    ctx,
		cancel: cancel,
	}
}

func (q *Queue) Name() string {
	return q.name
}

func (q *Queue) Add(job Job) error {
	select {
	case <-q.ctx.Done():
		return ErrQueueStopped
	default:
	}
	select {
	case <-q.ctx.Done():
		return ErrQueueStopped
	case q.jobs <- job:
		Log.Info("job added: %s", job.Name)
		return nil
	}
}

func (q *Queue) AddAll(jobs []Job) error {
	for _, j := range jobs {
		if err := q.Add(j); err != nil {
			return err
		}
	}
	return nil
}

func (q *Queue) Close() {
	q.closeOnce.Do(func() {
		close(q.jobs)
	})
}

func (q *Queue) Stop() {
	q.cancel()
}

func (q *Queue) Start(n int) {
	for i := range n {
		q.wg.Add(1)
		go q.worker(i)
	}
}

func (q *Queue) Wait() {
	q.wg.Wait()
}

func (q *Queue) worker(id int) {
	defer q.wg.Done()
	for {
		select {
		case <-q.ctx.Done():
			Log.Info("worker %d stopped for queue %s", id, q.name)
			return
		case job, ok := <-q.jobs:
			if !ok {
				Log.Info("worker %d finished for queue %s", id, q.name)
				return
			}
			Log.Info("worker %d running job: %s", id, job.Name)
			if err := job.Action(q.ctx); err != nil {
				Log.Error("job %q failed: %v", job.Name, err)
			}
		}
	}
}
