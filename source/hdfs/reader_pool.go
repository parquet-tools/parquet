package hdfs

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
)

type pooledHandle struct {
	file   hdfsFileReaderIface
	offset int64
}

// streamPool bounds open HDFS streams and reuses idle streams positioned at the requested offset.
type streamPool struct {
	client      hdfsClientIface
	ownedClient bool
	path        string
	limit       int

	mu     sync.Mutex
	cond   *sync.Cond
	slots  int
	idle   list.List
	closed bool
}

func newStreamPool(client hdfsClientIface, ownedClient bool, path string, limit int) *streamPool {
	p := &streamPool{
		client:      client,
		ownedClient: ownedClient,
		path:        path,
		limit:       limit,
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *streamPool) broadcast() {
	p.mu.Lock()
	p.cond.Broadcast()
	p.mu.Unlock()
}

// acquire returns an idle stream (preferring one already at wantOff) or opens a new one within limit.
func (p *streamPool) acquire(ctx context.Context, wantOff int64) (*pooledHandle, error) {
	stop := context.AfterFunc(ctx, p.broadcast)
	defer stop()

	p.mu.Lock()
	for {
		if p.closed {
			p.mu.Unlock()
			return nil, os.ErrClosed
		}
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return nil, err
		}
		if h := p.takeIdleLocked(wantOff); h != nil {
			p.mu.Unlock()
			return h, nil
		}
		if p.slots < p.limit {
			p.slots++
			p.mu.Unlock()
			file, err := p.client.Open(p.path)
			if err != nil {
				p.freeSlot()
				return nil, fmt.Errorf("open hdfs file %q: %w", p.path, err)
			}
			return &pooledHandle{file: file}, nil
		}
		p.cond.Wait()
	}
}

func (p *streamPool) takeIdleLocked(wantOff int64) *pooledHandle {
	for e := p.idle.Back(); e != nil; e = e.Prev() {
		h := e.Value.(*pooledHandle)
		if h.offset == wantOff {
			p.idle.Remove(e)
			return h
		}
	}
	if front := p.idle.Front(); front != nil {
		return p.idle.Remove(front).(*pooledHandle)
	}
	return nil
}

func (p *streamPool) put(h *pooledHandle) {
	p.mu.Lock()
	if p.closed {
		p.slots--
		p.cond.Broadcast()
		p.mu.Unlock()
		_ = h.file.Close()
		return
	}
	p.idle.PushBack(h)
	p.cond.Signal()
	p.mu.Unlock()
}

func (p *streamPool) discard(h *pooledHandle) error {
	err := h.file.Close()
	p.freeSlot()
	if err != nil {
		return fmt.Errorf("close HDFS file reader: %w", err)
	}
	return nil
}

func (p *streamPool) freeSlot() {
	p.mu.Lock()
	p.slots--
	p.cond.Signal()
	p.mu.Unlock()
}

func (p *streamPool) close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	var toClose []*pooledHandle
	for p.idle.Len() > 0 {
		h := p.idle.Remove(p.idle.Front()).(*pooledHandle)
		p.slots--
		toClose = append(toClose, h)
	}
	p.cond.Broadcast()
	p.mu.Unlock()

	var errs []error
	for _, h := range toClose {
		if err := h.file.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close HDFS file reader: %w", err))
		}
	}
	if p.ownedClient && p.client != nil {
		if err := p.client.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close HDFS client: %w", err))
		}
	}
	return errors.Join(errs...)
}
