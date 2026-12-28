package v2rayhttp

import (
	"context"
	"net/http"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/logger"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func NewH2CServer(ctx context.Context, logger logger.ContextLogger, options option.V2RayHTTPOptions, handler adapter.V2RayServerTransportHandler) (*Server, error) {
	server, err := NewServer(ctx, logger, options, nil, handler)
	if err != nil { return nil, err }
	server.httpServer.Handler = h2c.NewHandler(server, &http2.Server{})
	return server, nil
}
