package udsthin

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	pb "poc/gothin/udsthin/gcscorepb"
)

// Binary protocol constants matching gcs_uds/server/src/dataplane.rs.
const (
	dpCtrlAck    byte = 0x01
	dpCtrlCancel byte = 0xFF

	dpOpReadRangeRaw  byte = 0x21
	dpOpReadObjectRaw byte = 0x22
	dpOpReadRangeShm  byte = 0x23
	dpOpReadObjectShm byte = 0x24
	dpOpAllocShmPool  byte = 0x30

	dpFrameRawData    byte = 1
	dpFrameRawDataEOF byte = 2
	dpFrameEOF        byte = 3
	dpFrameMeta       byte = 4
	dpFrameErr        byte = 5
	dpFrameShmData    byte = 6
	dpFrameShmDataEOF byte = 7
	dpFrameCancelAck  byte = 8
)

const defaultDataPoolCap = 256

type dataConnPool struct {
	addr   string
	mu     sync.Mutex
	closed bool
	idle   chan *net.UnixConn
}

func newDataConnPool(sock string, capacity int) *dataConnPool {
	if capacity <= 0 {
		capacity = defaultDataPoolCap
	}
	addr := sock + ".data"
	if strings.HasPrefix(sock, "@") {
		addr = "\x00" + sock[1:] + ".data"
	}
	return &dataConnPool{
		addr: addr,
		idle: make(chan *net.UnixConn, capacity),
	}
}

func dialDataUDS(ctx context.Context, addr string) (*net.UnixConn, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", addr)
	if err != nil {
		return nil, err
	}
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		_ = conn.Close()
		return nil, errors.New("udsthin: expected UnixConn for data plane")
	}
	_ = uc.SetReadBuffer(4 << 20)
	_ = uc.SetWriteBuffer(4 << 20)
	return uc, nil
}

func (p *dataConnPool) get(ctx context.Context) (*net.UnixConn, error) {
	select {
	case uc := <-p.idle:
		if uc != nil {
			return uc, nil
		}
	default:
	}
	return dialDataUDS(ctx, p.addr)
}

func (p *dataConnPool) put(uc *net.UnixConn) {
	if uc == nil {
		return
	}
	_ = uc.SetDeadline(time.Time{})
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = uc.Close()
		return
	}
	select {
	case p.idle <- uc:
		p.mu.Unlock()
	default:
		p.mu.Unlock()
		_ = uc.Close()
	}
}

func (p *dataConnPool) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()
	for {
		select {
		case uc := <-p.idle:
			if uc != nil {
				_ = uc.Close()
			}
		default:
			return
		}
	}
}

func writeFull(c net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := c.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func readFrameErr(c net.Conn, code byte, msgLen uint32) error {
	var msg string
	if msgLen > 0 {
		buf := make([]byte, msgLen)
		if _, err := io.ReadFull(c, buf); err != nil {
			return err
		}
		msg = string(buf)
	}
	return mapErr(status.Error(codes.Code(code), msg))
}

func readFrameMeta(c net.Conn, metaLen uint32) (*pb.ObjectMeta, error) {
	buf := make([]byte, metaLen)
	if _, err := io.ReadFull(c, buf); err != nil {
		return nil, err
	}
	m := &pb.ObjectMeta{}
	if err := proto.Unmarshal(buf, m); err != nil {
		return nil, err
	}
	return m, nil
}

func encodeReadObjectReq(op byte, o *ObjectHandle, offset, length int64, batchBytes uint32, withShm bool, poolID uint64, laneID uint32) []byte {
	bucket := o.b.name
	obj := o.object
	sess := o.b.c.session
	fixed := 44
	if withShm {
		fixed = 56
	}
	payloadLen := fixed + len(bucket) + len(obj) + len(sess)
	buf := make([]byte, 6+payloadLen)
	buf[0] = op
	buf[1] = 0
	binary.LittleEndian.PutUint32(buf[2:6], uint32(payloadLen))
	p := buf[6:]
	binary.LittleEndian.PutUint64(p[0:8], uint64(offset))
	binary.LittleEndian.PutUint64(p[8:16], uint64(length))
	binary.LittleEndian.PutUint64(p[16:24], uint64(o.gen))
	if igm := o.ifGenMatch(); igm != nil {
		binary.LittleEndian.PutUint64(p[24:32], uint64(*igm))
	} else {
		binary.LittleEndian.PutUint64(p[24:32], 1<<63) // i64::MIN sentinel = unset
	}
	p[32] = byte(o.b.c.opts.Transport)
	p[33] = 0
	binary.LittleEndian.PutUint16(p[34:36], uint16(len(bucket)))
	binary.LittleEndian.PutUint16(p[36:38], uint16(len(obj)))
	binary.LittleEndian.PutUint16(p[38:40], uint16(len(sess)))
	binary.LittleEndian.PutUint32(p[40:44], batchBytes)
	if withShm {
		binary.LittleEndian.PutUint64(p[44:52], poolID)
		binary.LittleEndian.PutUint32(p[52:56], laneID)
	}
	cur := fixed
	copy(p[cur:], bucket)
	cur += len(bucket)
	copy(p[cur:], obj)
	cur += len(obj)
	copy(p[cur:], sess)
	return buf
}

// readRangeRaw executes a BidiReadObject ReadRange over a pooled raw UDS socket,
// reading payload bytes directly from the socket into caller's p (zero extra copies).
func (op *Opened) readRangeRaw(ctx context.Context, p []byte, off int64) (int, error) {
	conn, err := op.c.dp.get(ctx)
	if err != nil {
		return 0, err
	}
	var stopCancel func() bool
	if ctx.Done() != nil {
		stopCancel = context.AfterFunc(ctx, func() {
			_ = conn.SetDeadline(time.Unix(1, 0))
		})
	}
	reusable := false
	defer func() {
		if stopCancel != nil && !stopCancel() {
			reusable = false
		}
		if reusable {
			op.c.dp.put(conn)
		} else {
			_ = conn.Close()
		}
	}()

	var req [34]byte
	req[0] = dpOpReadRangeRaw
	req[1] = 0
	binary.LittleEndian.PutUint32(req[2:6], 28)
	binary.LittleEndian.PutUint64(req[6:14], op.handle)
	binary.LittleEndian.PutUint64(req[14:22], uint64(off))
	binary.LittleEndian.PutUint64(req[22:30], uint64(len(p)))
	binary.LittleEndian.PutUint32(req[30:34], op.c.opts.ChunkSize)
	if err := writeFull(conn, req[:]); err != nil {
		return 0, err
	}

	var hdr [8]byte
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
		case dpFrameRawData, dpFrameRawDataEOF:
			rem := int(flen)
			if n+rem <= len(p) {
				if rem > 0 {
					if _, err := io.ReadFull(conn, p[n:n+rem]); err != nil {
						if ctx.Err() != nil {
							return n, ctx.Err()
						}
						return n, err
					}
					n += rem
				}
			} else {
				// Copy what fits into p, discard any overflow to keep stream framed.
				fit := len(p) - n
				if fit > 0 {
					if _, err := io.ReadFull(conn, p[n:n+fit]); err != nil {
						return n, err
					}
					n += fit
				}
				if _, err := io.CopyN(io.Discard, conn, int64(rem-fit)); err != nil {
					return n, err
				}
			}
			if ft == dpFrameRawDataEOF {
				reusable = true
				if n < len(p) {
					return n, io.ErrUnexpectedEOF
				}
				return n, nil
			}
		case dpFrameEOF:
			reusable = true
			if n < len(p) {
				return n, io.ErrUnexpectedEOF
			}
			return n, nil
		case dpFrameErr:
			err := readFrameErr(conn, aux, flen)
			if err != nil {
				reusable = true
			}
			return n, err
		default:
			return n, fmt.Errorf("udsthin: unexpected raw data frame type %d", ft)
		}
	}
}

// rawDataStream backs a *Reader for Tier 2 raw UDS streaming reads.
type rawDataStream struct {
	pool       *dataConnPool
	conn       *net.UnixConn
	ctx        context.Context
	stopCancel func() bool
	frameRem   int
	eofOnDrain bool
	eof        bool
	closed     bool
}

func (o *ObjectHandle) openReadObjectRaw(ctx context.Context, offset, length int64) (*Reader, error) {
	conn, err := o.b.c.dp.get(ctx)
	if err != nil {
		return nil, err
	}
	var stopCancel func() bool
	if ctx.Done() != nil {
		stopCancel = context.AfterFunc(ctx, func() {
			_ = conn.SetDeadline(time.Unix(1, 0))
		})
	}
	cleanupErr := func() {
		if stopCancel != nil {
			stopCancel()
		}
		_ = conn.Close()
	}

	req := encodeReadObjectReq(dpOpReadObjectRaw, o, offset, length, o.b.c.opts.ChunkSize, false, 0, 0)
	if err := writeFull(conn, req); err != nil {
		cleanupErr()
		return nil, err
	}

	var hdr [8]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		cleanupErr()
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
		reusable := stopCancel == nil || stopCancel()
		if reusable {
			o.b.c.dp.put(conn)
		} else {
			_ = conn.Close()
		}
		return nil, rerr
	}
	if ft != dpFrameMeta {
		cleanupErr()
		return nil, fmt.Errorf("udsthin: expected META frame, got %d", ft)
	}
	meta, err := readFrameMeta(conn, flen)
	if err != nil {
		cleanupErr()
		return nil, err
	}
	rs := &rawDataStream{
		pool:       o.b.c.dp,
		conn:       conn,
		ctx:        ctx,
		stopCancel: stopCancel,
	}
	r := &Reader{raw: rs}
	r.setMeta(meta, offset, length)
	return r, nil
}

func (s *rawDataStream) finish(reusable bool) {
	if s.closed {
		return
	}
	s.closed = true
	if s.stopCancel != nil && !s.stopCancel() {
		reusable = false
	}
	if reusable && s.conn != nil {
		s.pool.put(s.conn)
	} else if s.conn != nil {
		_ = s.conn.Close()
	}
	s.conn = nil
}

func (s *rawDataStream) Read(p []byte) (int, error) {
	n := 0
	var hdr [8]byte
	for n < len(p) {
		if s.frameRem > 0 {
			want := min(len(p)-n, s.frameRem)
			k, err := s.conn.Read(p[n : n+want])
			n += k
			s.frameRem -= k
			if s.frameRem == 0 && s.eofOnDrain {
				s.eof = true
				s.finish(true)
				break
			}
			if err != nil {
				s.finish(false)
				if s.ctx.Err() != nil {
					return n, s.ctx.Err()
				}
				return n, err
			}
			continue
		}
		if s.eof {
			break
		}
		if _, err := io.ReadFull(s.conn, hdr[:]); err != nil {
			s.finish(false)
			if s.ctx.Err() != nil {
				return n, s.ctx.Err()
			}
			return n, err
		}
		ft := hdr[0]
		aux := hdr[1]
		flen := binary.LittleEndian.Uint32(hdr[4:8])
		switch ft {
		case dpFrameRawData:
			s.frameRem = int(flen)
			s.eofOnDrain = false
		case dpFrameRawDataEOF:
			s.frameRem = int(flen)
			s.eofOnDrain = true
			if s.frameRem == 0 {
				s.eof = true
				s.finish(true)
			}
		case dpFrameEOF:
			s.eof = true
			s.finish(true)
		case dpFrameErr:
			err := readFrameErr(s.conn, aux, flen)
			s.eof = true
			s.finish(true)
			return n, err
		default:
			s.finish(false)
			return n, fmt.Errorf("udsthin: unexpected raw stream frame %d", ft)
		}
	}
	if n == 0 && s.eof {
		return 0, io.EOF
	}
	return n, nil
}

func (s *rawDataStream) Close() error {
	s.finish(s.eof)
	return nil
}

func (r *Reader) setMeta(m *pb.ObjectMeta, offset, length int64) {
	if m == nil {
		return
	}
	r.Attrs = storage.ReaderObjectAttrs{
		Size:            m.Size,
		StartOffset:     max(offset, 0),
		ContentType:     m.ContentType,
		ContentEncoding: m.ContentEncoding,
		Generation:      m.Generation,
		Metageneration:  m.Metageneration,
		CRC32C:          m.Crc32C,
	}
	if length >= 0 {
		r.remain = min(length, m.Size-max(offset, 0))
	} else {
		r.remain = m.Size - max(offset, 0)
	}
}
