//go:build !linux

package udsthin

import (
	"context"
	"errors"
)

type shmPool struct{}

type shmPoolStream struct{}

func openShmPool(_ context.Context, _ string, _, _, _ int) (*shmPool, error) {
	return nil, ErrShmUnsupported
}

func (p *shmPool) close() {}

func (op *Opened) readRangeShm(ctx context.Context, p []byte, off int64) (int, error) {
	return op.readRangeRaw(ctx, p, off)
}

func (o *ObjectHandle) openReadObjectShm(ctx context.Context, offset, length int64) (*Reader, error) {
	return o.openReadObjectRaw(ctx, offset, length)
}

func (s *shmPoolStream) Read(_ []byte) (int, error) {
	return 0, errors.New("udsthin: shm stream unavailable on this platform")
}

func (s *shmPoolStream) Close() error { return nil }
