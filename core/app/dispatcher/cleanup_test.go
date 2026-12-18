package dispatcher

import (
	"context"
	"io"
	"net/netip"
	"testing"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/limiter"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/transport"
)

type nopReader struct{}

func (nopReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return nil, io.EOF
}

type noopOutboundHandler struct{}

func (*noopOutboundHandler) Start() error                              { return nil }
func (*noopOutboundHandler) Close() error                              { return nil }
func (*noopOutboundHandler) Tag() string                               { return "default" }
func (*noopOutboundHandler) Dispatch(context.Context, *transport.Link) {}
func (*noopOutboundHandler) SenderSettings() *serial.TypedMessage      { return nil }
func (*noopOutboundHandler) ProxySettings() *serial.TypedMessage       { return nil }

type noopOutboundManager struct {
	handler outbound.Handler
}

func (*noopOutboundManager) Type() interface{} { return outbound.ManagerType() }
func (*noopOutboundManager) Start() error      { return nil }
func (*noopOutboundManager) Close() error      { return nil }
func (m *noopOutboundManager) GetHandler(string) outbound.Handler {
	return m.handler
}
func (m *noopOutboundManager) GetDefaultHandler() outbound.Handler { return m.handler }
func (*noopOutboundManager) AddHandler(context.Context, outbound.Handler) error {
	return nil
}
func (*noopOutboundManager) RemoveHandler(context.Context, string) error { return nil }
func (*noopOutboundManager) ListHandlers(context.Context) []outbound.Handler {
	return nil
}

func TestManagedWriterRemovesEmptyLinkManager(t *testing.T) {
	limiter.Init()
	const nodeTag = "node-dispatch-cleanup"
	l := limiter.AddLimiter("vless", nodeTag, 0, []panel.UserInfo{{
		Id: 1, Uuid: "uuid-dispatch",
	}}, nil)
	defer limiter.DeleteLimiter(nodeTag)

	tag := format.UserTag(nodeTag, "uuid-dispatch")
	_, state, reject := l.CheckLimit(tag, netip.MustParseAddr("1.2.3.4"), true)
	if reject || state == nil {
		t.Fatalf("CheckLimit: reject=%v state=%v", reject, state)
	}

	d := &DefaultDispatcher{}
	mw := &ManagedWriter{writer: &nopWriter{}, ipState: state}
	d.addManagedLink(tag, mw, nil)
	if _, ok := d.LinkManagers.Load(tag); !ok {
		t.Fatal("link manager should exist while a link is active")
	}

	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	// Closing again must be safe and must not resurrect or re-register anything.
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.LinkManagers.Load(tag); ok {
		t.Fatal("empty link manager should be removed after the last writer closes")
	}
	online, _ := l.GetOnlineDevice(0)
	if len(online) != 0 {
		t.Fatalf("online devices = %d, want 0 after release", len(online))
	}
}

// TestDispatchLinkCleanupWithoutOutboundClose exercises the list/lease path
// used by VLESS/TUIC/Hysteria2: an outbound that returns without closing
// link.Writer must still have its dispatcher tracking released.
func TestDispatchLinkCleanupWithoutOutboundClose(t *testing.T) {
	limiter.Init()
	const nodeTag = "node-dispatchlink-cleanup"
	l := limiter.AddLimiter("vless", nodeTag, 0, []panel.UserInfo{{
		Id: 1, Uuid: "uuid-dispatchlink",
	}}, nil)
	defer limiter.DeleteLimiter(nodeTag)

	tag := format.UserTag(nodeTag, "uuid-dispatchlink")
	ctx := context.Background()
	ctx = session.ContextWithInbound(ctx, &session.Inbound{
		Source: net.TCPDestination(net.ParseAddress("1.2.3.4"), 1234),
		Tag:    nodeTag,
		User:   &protocol.MemoryUser{Email: tag},
	})
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{}})
	ctx = session.ContextWithContent(ctx, &session.Content{})

	d := &DefaultDispatcher{ohm: &noopOutboundManager{handler: &noopOutboundHandler{}}}
	link := &transport.Link{
		Reader: &buf.TimeoutWrapperReader{Reader: nopReader{}},
		Writer: &nopWriter{},
	}
	if err := d.DispatchLink(ctx, net.TCPDestination(net.ParseAddress("1.1.1.1"), 80), link); err != nil {
		t.Fatal(err)
	}

	if _, ok := d.LinkManagers.Load(tag); ok {
		t.Fatal("link manager leaked after DispatchLink returned")
	}
	online, _ := l.GetOnlineDevice(0)
	if len(online) != 0 {
		t.Fatalf("online devices = %d, want 0 after DispatchLink returns", len(online))
	}
}
