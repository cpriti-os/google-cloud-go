//go:build linux

package udsthin

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// shmPool manages ONE pre-mapped sealed memfd region partitioned into disjoint
// multi-slot lanes. Allocated once at Client initialization (zero mmap/munmap
// on the hot path); released cleanly on Client.Close() or process exit.
type shmPool struct {
	id           uint64
	addr         string
	numLanes     int
	slotsPerLane int
	slotSize     int
	mem          []byte // mmap'd PROT_READ, MAP_SHARED
	ctrlConn     *net.UnixConn
	fd           int

	mu     sync.Mutex
	closed bool
	lanes  chan *shmLane
}

type shmLane struct {
	id   uint32
	conn *net.UnixConn
}

func openShmPool(ctx context.Context, dpAddr string, numLanes, slotsPerLane, slotSize int) (*shmPool, error) {
	if numLanes <= 0 {
		numLanes = 256
	}
	if slotsPerLane <= 0 {
		slotsPerLane = 2
	}
	if slotSize <= 0 {
		slotSize = 4 << 20
	}
	ctrlConn, err := dialDataUDS(ctx, dpAddr)
	if err != nil {
		return nil, fmt.Errorf("shm pool dial: %w", err)
	}
	var req [18]byte
	req[0] = dpOpAllocShmPool
	req[1] = 0
	binary.LittleEndian.PutUint32(req[2:6], 12)
	binary.LittleEndian.PutUint32(req[6:10], uint32(numLanes))
	binary.LittleEndian.PutUint32(req[10:14], uint32(slotsPerLane))
	binary.LittleEndian.PutUint32(req[14:18], uint32(slotSize))
	if err := writeFull(ctrlConn, req[:]); err != nil {
		_ = ctrlConn.Close()
		return nil, fmt.Errorf("shm pool request: %w", err)
	}

	buf := make([]byte, 24)
	oob := make([]byte, syscall.CmsgSpace(4))
	n, oobn, _, _, err := ctrlConn.ReadMsgUnix(buf, oob)
	if err != nil {
		_ = ctrlConn.Close()
		return nil, fmt.Errorf("shm pool handshake: %w", err)
	}
	if n != 24 {
		_ = ctrlConn.Close()
		return nil, errors.New("short shm pool handshake")
	}
	if st := binary.LittleEndian.Uint32(buf[0:4]); st != 0 {
		_ = ctrlConn.Close()
		return nil, fmt.Errorf("shm pool alloc rejected (status=%d)", st)
	}
	msgs, err := syscall.ParseSocketControlMessage(oob[:oobn])
	if err != nil || len(msgs) == 0 {
		_ = ctrlConn.Close()
		return nil, fmt.Errorf("shm pool missing SCM_RIGHTS: %v", err)
	}
	fds, err := syscall.ParseUnixRights(&msgs[0])
	if err != nil || len(fds) == 0 {
		_ = ctrlConn.Close()
		return nil, fmt.Errorf("shm pool parse rights: %v", err)
	}
	poolID := binary.LittleEndian.Uint64(buf[4:12])
	totalSize := binary.LittleEndian.Uint64(buf[12:20])
	srvSlotSize := int(binary.LittleEndian.Uint32(buf[20:24]))
	mem, err := syscall.Mmap(fds[0], 0, int(totalSize), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		_ = syscall.Close(fds[0])
		_ = ctrlConn.Close()
		return nil, fmt.Errorf("shm pool mmap (%d bytes): %w", totalSize, err)
	}
	_ = unix.Madvise(mem, unix.MADV_HUGEPAGE)
	lanes := make(chan *shmLane, numLanes)
	for i := 0; i < numLanes; i++ {
		lanes <- &shmLane{id: uint32(i)}
	}
	return &shmPool{
		id:           poolID,
		addr:         dpAddr,
		numLanes:     numLanes,
		slotsPerLane: slotsPerLane,
		slotSize:     srvSlotSize,
		mem:          mem,
		ctrlConn:     ctrlConn,
		fd:           fds[0],
		lanes:        lanes,
	}, nil
}

func (p *shmPool) slotSlice(laneID uint32, slotIdx byte, length uint32) ([]byte, error) {
	if int(slotIdx) >= p.slotsPerLane || int(length) > p.slotSize {
		return nil, fmt.Errorf("udsthin: invalid shm slot (%d, len=%d)", slotIdx, length)
	}
	off := (int(laneID)*p.slotsPerLane + int(slotIdx)) * p.slotSize
	return p.mem[off : off+int(length)], nil
}

func (p *shmPool) acquireLane(ctx context.Context) (*shmLane, error) {
	select {
	case lane := <-p.lanes:
		if lane.conn == nil {
			conn, err := dialDataUDS(ctx, p.addr)
			if err != nil {
				p.lanes <- lane
				return nil, err
			}
			lane.conn = conn
		}
		return lane, nil
	default:
		// All lanes currently busy; caller falls back to Tier 2 Raw UDS.
		return nil, nil
	}
}

func (p *shmPool) releaseLane(lane *shmLane, keepConn bool) {
	if lane == nil {
		return
	}
	if lane.conn != nil {
		if keepConn {
			_ = lane.conn.SetDeadline(time.Time{})
		} else {
			_ = lane.conn.Close()
			lane.conn = nil
		}
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		if lane.conn != nil {
			_ = lane.conn.Close()
		}
		return
	}
	p.lanes <- lane
	p.mu.Unlock()
}

// cancelAndDrain asks the server to stop touching lane memory and waits for FRAME_CANCEL_ACK.
// Returns true if the lane is cleanly synchronized and safe to reuse.
func (p *shmPool) cancelAndDrain(lane *shmLane) bool {
	if lane == nil || lane.conn == nil {
		return false
	}
	_ = lane.conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := lane.conn.Write([]byte{dpCtrlCancel}); err != nil {
		return false
	}
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(lane.conn, hdr[:]); err != nil {
			return false
		}
		ft := hdr[0]
		flen := binary.LittleEndian.Uint32(hdr[4:8])
		switch ft {
		case dpFrameCancelAck:
			return true
		case dpFrameShmData, dpFrameShmDataEOF, dpFrameEOF:
			// Discard any in-flight SHM notifications sent before server saw CANCEL.
		case dpFrameErr, dpFrameMeta, dpFrameRawData, dpFrameRawDataEOF:
			if flen > 0 {
				if _, err := io.CopyN(io.Discard, lane.conn, int64(flen)); err != nil {
					return false
				}
			}
		default:
			return false
		}
	}
}

func (p *shmPool) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()
	for {
		select {
		case lane := <-p.lanes:
			if lane != nil && lane.conn != nil {
				_ = lane.conn.Close()
			}
		default:
			_ = syscall.Munmap(p.mem)
			_ = syscall.Close(p.fd)
			_ = p.ctrlConn.Close()
			return
		}
	}
}

// readRangeShm executes a BidiReadObject ReadRange via a pre-mapped SHM lane
// (zero kernel payload copies, pipelined multi-slot double buffering).
func (op *Opened) readRangeShm(ctx context.Context, p []byte, off int64) (int, error) {
	pool := op.c.shmPool
	lane, err := pool.acquireLane(ctx)
	if err != nil {
		return 0, err
	}
	if lane == nil {
		return op.readRangeRaw(ctx, p, off)
	}
	conn := lane.conn
	var stopCancel func() bool
	if ctx.Done() != nil {
		stopCancel = context.AfterFunc(ctx, func() {
			_ = conn.SetDeadline(time.Unix(1, 0))
		})
	}
	cleanEOF := false
	defer func() {
		cancelled := stopCancel != nil && !stopCancel()
		if cleanEOF && !cancelled {
			pool.releaseLane(lane, true)
			return
		}
		if pool.cancelAndDrain(lane) {
			pool.releaseLane(lane, true)
			return
		}
		// Could not confirm server stopped touching this lane: close conn and retire lane safely.
		_ = conn.Close()
		lane.conn = nil
	}()

	var req [42]byte
	req[0] = dpOpReadRangeShm
	req[1] = 0
	binary.LittleEndian.PutUint32(req[2:6], 36)
	binary.LittleEndian.PutUint64(req[6:14], op.handle)
	binary.LittleEndian.PutUint64(req[14:22], uint64(off))
	binary.LittleEndian.PutUint64(req[22:30], uint64(len(p)))
	binary.LittleEndian.PutUint64(req[30:38], pool.id)
	binary.LittleEndian.PutUint32(req[38:42], lane.id)
	if err := writeFull(conn, req[:]); err != nil {
		return 0, err
	}

	var hdr [8]byte
	ack := [1]byte{dpCtrlAck}
	n := 0
	for {
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			if ctx.Err() != nil {
				return n, ctx.Err()
			}
			return n, err
		}
		ft := hdr[0]
		aux := hdr[1]
		flen := binary.LittleEndian.Uint32(hdr[4:8])
		switch ft {
		case dpFrameShmData:
			src, serr := pool.slotSlice(lane.id, aux, flen)
			if serr != nil {
				return n, serr
			}
			n += copy(p[n:], src)
			if _, werr := conn.Write(ack[:]); werr != nil {
				return n, werr
			}
		case dpFrameShmDataEOF:
			src, serr := pool.slotSlice(lane.id, aux, flen)
			if serr != nil {
				return n, serr
			}
			n += copy(p[n:], src)
			cleanEOF = true
			if n < len(p) {
				return n, io.ErrUnexpectedEOF
			}
			return n, nil
		case dpFrameEOF:
			cleanEOF = true
			if n < len(p) {
				return n, io.ErrUnexpectedEOF
			}
			return n, nil
		case dpFrameErr:
			err := readFrameErr(conn, aux, flen)
			cleanEOF = true
			return n, err
		default:
			return n, fmt.Errorf("udsthin: unexpected shm frame type %d", ft)
		}
	}
}

// shmPoolStream backs a *Reader for Tier 3 pre-mapped SHM streaming reads.
type shmPoolStream struct {
	pool       *shmPool
	lane       *shmLane
	ctx        context.Context
	stopCancel func() bool
	cur        []byte
	needAck    bool
	eof        bool
	closed     bool
}

func (o *ObjectHandle) openReadObjectShm(ctx context.Context, offset, length int64) (*Reader, error) {
	pool := o.b.c.shmPool
	lane, err := pool.acquireLane(ctx)
	if err != nil {
		return nil, err
	}
	if lane == nil {
		return o.openReadObjectRaw(ctx, offset, length)
	}
	conn := lane.conn
	var stopCancel func() bool
	if ctx.Done() != nil {
		stopCancel = context.AfterFunc(ctx, func() {
			_ = conn.SetDeadline(time.Unix(1, 0))
		})
	}
	abortLane := func() {
		if stopCancel != nil {
			stopCancel()
		}
		if pool.cancelAndDrain(lane) {
			pool.releaseLane(lane, true)
			return
		}
		_ = conn.Close()
		lane.conn = nil
	}

	req := encodeReadObjectReq(dpOpReadObjectShm, o, offset, length, 0, true, pool.id, lane.id)
	if err := writeFull(conn, req); err != nil {
		abortLane()
		return nil, err
	}

	var hdr [8]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		abortLane()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	ft := hdr[0]
	aux := hdr[1]
	flen := binary.LittleEndian.Uint32(hdr[4:8])
	if ft == dpFrameErr {
		rerr := readFrameErr(conn, aux, flen)
		cancelled := stopCancel != nil && !stopCancel()
		if !cancelled {
			pool.releaseLane(lane, true)
		} else if pool.cancelAndDrain(lane) {
			pool.releaseLane(lane, true)
		} else {
			_ = conn.Close()
			lane.conn = nil
		}
		return nil, rerr
	}
	if ft != dpFrameMeta {
		abortLane()
		return nil, fmt.Errorf("udsthin: expected META frame on shm, got %d", ft)
	}
	meta, err := readFrameMeta(conn, flen)
	if err != nil {
		abortLane()
		return nil, err
	}
	ss := &shmPoolStream{
		pool:       pool,
		lane:       lane,
		ctx:        ctx,
		stopCancel: stopCancel,
	}
	r := &Reader{shm: ss}
	r.setMeta(meta, offset, length)
	return r, nil
}

func (s *shmPoolStream) release(cleanEOF bool) {
	if s.closed {
		return
	}
	s.closed = true
	s.cur = nil
	cancelled := s.stopCancel != nil && !s.stopCancel()
	if cleanEOF && !cancelled {
		s.pool.releaseLane(s.lane, true)
		s.lane = nil
		return
	}
	if s.pool.cancelAndDrain(s.lane) {
		s.pool.releaseLane(s.lane, true)
		s.lane = nil
		return
	}
	if s.lane != nil && s.lane.conn != nil {
		_ = s.lane.conn.Close()
		s.lane.conn = nil
	}
	s.lane = nil
}

func (s *shmPoolStream) Read(p []byte) (int, error) {
	n := 0
	var hdr [8]byte
	ack := [1]byte{dpCtrlAck}
	for n < len(p) {
		if len(s.cur) > 0 {
			k := copy(p[n:], s.cur)
			s.cur = s.cur[k:]
			n += k
			if len(s.cur) == 0 {
				if s.needAck {
					s.needAck = false
					if _, err := s.lane.conn.Write(ack[:]); err != nil {
						s.release(false)
						return n, err
					}
				}
				if s.eof {
					s.release(true)
					break
				}
			}
			continue
		}
		if s.eof {
			break
		}
		if _, err := io.ReadFull(s.lane.conn, hdr[:]); err != nil {
			s.release(false)
			if s.ctx.Err() != nil {
				return n, s.ctx.Err()
			}
			return n, err
		}
		ft := hdr[0]
		aux := hdr[1]
		flen := binary.LittleEndian.Uint32(hdr[4:8])
		switch ft {
		case dpFrameShmData:
			src, err := s.pool.slotSlice(s.lane.id, aux, flen)
			if err != nil {
				s.release(false)
				return n, err
			}
			s.cur = src
			s.needAck = true
		case dpFrameShmDataEOF:
			src, err := s.pool.slotSlice(s.lane.id, aux, flen)
			if err != nil {
				s.release(false)
				return n, err
			}
			s.cur = src
			s.needAck = false
			s.eof = true
			if len(s.cur) == 0 {
				s.release(true)
			}
		case dpFrameEOF:
			s.eof = true
			s.release(true)
		case dpFrameErr:
			err := readFrameErr(s.lane.conn, aux, flen)
			s.eof = true
			s.release(true)
			return n, err
		default:
			s.release(false)
			return n, fmt.Errorf("udsthin: unexpected shm stream frame %d", ft)
		}
	}
	if n == 0 && s.eof {
		return 0, io.EOF
	}
	return n, nil
}

func (s *shmPoolStream) Close() error {
	s.release(s.eof)
	return nil
}
