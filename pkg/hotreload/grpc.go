package hotreload

import (
	"sync"

	"google.golang.org/grpc"
)

// GRPCServer holds the *grpc.Server created lazily by zrpc when Start calls
// the registration callback. It serializes hot-reload stop/register races.
type GRPCServer struct {
	mu     sync.Mutex
	server *grpc.Server
}

func (g *GRPCServer) Set(server *grpc.Server) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.server = server
}

// GracefulStop stops the currently registered grpc server, if any. Calling it
// before the first registration (for example on a build that never started)
// is a no-op instead of a nil-pointer panic.
func (g *GRPCServer) GracefulStop() {
	g.mu.Lock()
	server := g.server
	g.server = nil
	g.mu.Unlock()
	if server != nil {
		server.GracefulStop()
	}
}
