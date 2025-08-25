//go:build windows
// +build windows

package client

import (
	"context"

	"github.com/smallnest/rpcx/log"
)

// SendFile sends a local file to the server.
// fileName is the path of local file.
// rateInBytesPerSecond can limit bandwidth of sending,  0 means does not limit the bandwidth, unit is bytes / second.
func (c *xClient) SendFileDirectIO(ctx context.Context, fileName string, rateInBytesPerSecond int64, meta map[string]string) error {
	log.Debugf("Warning: direct io in windows not support yet")
	return c.SendFileByOffset(ctx, fileName, rateInBytesPerSecond, meta, 0)
}

// SendFile sends a local file to the server.
// fileName is the path of local file.
// rateInBytesPerSecond can limit bandwidth of sending,  0 means does not limit the bandwidth, unit is bytes / second.
func (c *xClient) SendFileByOffsetDirectIO(ctx context.Context, fileName string, rateInBytesPerSecond int64, meta map[string]string, breakPoint int64) error {
	log.Debugf("Warning: direct io in windows not support yet")
	return c.SendFileByOffset(ctx, fileName, rateInBytesPerSecond, meta, breakPoint)
}
