package dispatcher

import (
	sync "sync"
	"sync/atomic"

	"github.com/wyx2685/v2node/limiter"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
)

type ManagedWriter struct {
	writer      buf.Writer
	manager     *LinkManager
	userCounter *atomic.Int64
	ipCounter   *atomic.Int64
	pending     atomic.Int64
	peer        *trafficWriter
	ipState     *limiter.IPState
	releaseOnce sync.Once
	finishOnce  sync.Once
	closeErr    error
}

func (w *ManagedWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if n := int64(mb.Len()); n > 0 {
		if w.pending.Add(n) >= trafficFlushThreshold {
			w.flush()
		}
	}
	return w.writer.WriteMultiBuffer(mb)
}

func (w *ManagedWriter) flush() {
	n := w.pending.Swap(0)
	if n == 0 {
		return
	}
	if w.userCounter != nil {
		w.userCounter.Add(n)
	}
	if w.ipCounter != nil {
		w.ipCounter.Add(n)
	}
}

// Flush commits locally buffered counters. It is called before traffic
// snapshots so that bytes not yet reaching the flush threshold are not lost.
func (w *ManagedWriter) Flush() {
	w.flush()
	if w.peer != nil {
		w.peer.flush()
	}
}

// release performs the bookkeeping shared by Close and Interrupt. It is
// idempotent so that outbound handlers, inbound handlers, and the dispatch
// fallback can all clean up the same connection safely.
func (w *ManagedWriter) release() {
	w.releaseOnce.Do(func() {
		w.Flush()
		if w.ipState != nil {
			w.ipState.Release()
		}
		if w.manager != nil {
			w.manager.RemoveWriter(w)
		}
	})
}

func (w *ManagedWriter) finish(interrupt bool) {
	w.release()
	w.finishOnce.Do(func() {
		if interrupt {
			common.Interrupt(w.writer)
			return
		}
		w.closeErr = common.Close(w.writer)
	})
}

func (w *ManagedWriter) Close() error {
	w.finish(false)
	return w.closeErr
}

func (w *ManagedWriter) Interrupt() {
	w.finish(true)
}

type LinkManager struct {
	links  map[*ManagedWriter]buf.Reader
	mu     sync.RWMutex
	closed bool
	owner  *DefaultDispatcher
	key    string
}

func newLinkManager(owner *DefaultDispatcher, key string) *LinkManager {
	return &LinkManager{
		links: make(map[*ManagedWriter]buf.Reader),
		owner: owner,
		key:   key,
	}
}

// AddLink reports whether the writer was registered. A false result means the
// manager was closed (its last link ended or the user was removed) and the
// caller must retry with a fresh manager.
func (m *LinkManager) AddLink(writer *ManagedWriter, reader buf.Reader) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	m.links[writer] = reader
	return true
}

func (m *LinkManager) RemoveWriter(writer *ManagedWriter) {
	m.mu.Lock()
	if !m.closed {
		delete(m.links, writer)
		if len(m.links) == 0 && m.owner != nil && m.key != "" {
			m.closed = true
			m.owner.LinkManagers.CompareAndDelete(m.key, m)
		}
	}
	m.mu.Unlock()
}

func (m *LinkManager) CloseAll() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	if m.owner != nil && m.key != "" {
		m.owner.LinkManagers.CompareAndDelete(m.key, m)
	}

	links := m.links
	m.links = make(map[*ManagedWriter]buf.Reader)
	m.mu.Unlock()

	for w, r := range links {
		// Flush both directions before releasing the device reference.
		w.Flush()
		if f, ok := r.(interface{ Flush() }); ok {
			f.Flush()
		}
		common.Close(w)
		common.Interrupt(r)
	}
}

// Flush commits buffered counters for every active link.
func (m *LinkManager) Flush() {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for w, r := range m.links {
		w.Flush()
		if f, ok := r.(interface{ Flush() }); ok {
			f.Flush()
		}
	}
}
