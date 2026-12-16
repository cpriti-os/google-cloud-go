package udsthin

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
	pb "poc/gothin/udsthin/gcscorepb"
)

func makePattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((i*31 + 17) & 0xff)
	}
	return b
}

func startMockRawDataServer(t *testing.T, sock string, payload []byte) {
	t.Helper()
	dpPath := sock + ".data"
	ln, err := net.Listen("unix", dpPath)
	if err != nil {
		t.Fatalf("listen %s: %v", dpPath, err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go handleMockRawConn(conn, payload)
		}
	}()
}

func writeFrame(c net.Conn, ft, aux byte, body []byte) error {
	var hdr [8]byte
	hdr[0] = ft
	hdr[1] = aux
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(body)))
	if err := writeFull(c, hdr[:]); err != nil {
		return err
	}
	if len(body) > 0 {
		return writeFull(c, body)
	}
	return nil
}

func handleMockRawConn(c net.Conn, payload []byte) {
	defer c.Close()
	for {
		var hdr [6]byte
		if _, err := io.ReadFull(c, hdr[:]); err != nil {
			return
		}
		op := hdr[0]
		plen := binary.LittleEndian.Uint32(hdr[2:6])
		req := make([]byte, plen)
		if _, err := io.ReadFull(c, req); err != nil {
			return
		}
		switch op {
		case dpOpReadRangeRaw:
			handle := binary.LittleEndian.Uint64(req[0:8])
			off := int(int64(binary.LittleEndian.Uint64(req[8:16])))
			length := int(int64(binary.LittleEndian.Uint64(req[16:24])))
			if handle == 404 {
				_ = writeFrame(c, dpFrameErr, byte(codes.NotFound), []byte("missing"))
				continue
			}
			if handle == 999 {
				// Simulate slow/hung stream for cancellation test.
				time.Sleep(5 * time.Second)
				return
			}
			slice := payload[off:min(off+length, len(payload))]
			// Stream in irregular chunks to exercise reassembly.
			const step = 131072 + 37
			for pos := 0; pos < len(slice); pos += step {
				end := min(pos+step, len(slice))
				ft := dpFrameRawData
				if end == len(slice) {
					ft = dpFrameRawDataEOF
				}
				if err := writeFrame(c, ft, 0, slice[pos:end]); err != nil {
					return
				}
			}
		case dpOpReadObjectRaw:
			off := int(int64(binary.LittleEndian.Uint64(req[0:8])))
			length := int(int64(binary.LittleEndian.Uint64(req[8:16])))
			bLen := int(binary.LittleEndian.Uint16(req[34:36]))
			oLen := int(binary.LittleEndian.Uint16(req[36:38]))
			obj := string(req[44+bLen : 44+bLen+oLen])
			if obj == "missing" {
				_ = writeFrame(c, dpFrameErr, byte(codes.NotFound), []byte("not found"))
				continue
			}
			if obj == "precond" {
				_ = writeFrame(c, dpFrameErr, byte(codes.FailedPrecondition), []byte("gen mismatch"))
				continue
			}
			metaBytes, _ := proto.Marshal(&pb.ObjectMeta{
				Size:        int64(len(payload)),
				Generation:  42,
				ContentType: "application/octet-stream",
			})
			if err := writeFrame(c, dpFrameMeta, 0, metaBytes); err != nil {
				return
			}
			end := len(payload)
			if length >= 0 {
				end = min(off+length, len(payload))
			}
			slice := payload[off:end]
			const step = 65536 + 19
			for pos := 0; pos < len(slice); pos += step {
				chunkEnd := min(pos+step, len(slice))
				ft := dpFrameRawData
				if chunkEnd == len(slice) {
					ft = dpFrameRawDataEOF
				}
				if err := writeFrame(c, ft, 0, slice[pos:chunkEnd]); err != nil {
					return
				}
			}
		}
	}
}

func TestRawDataPlaneReadRangeAndReader(t *testing.T) {
	payload := makePattern(1024*1024 + 12345)
	sock := filepath.Join(t.TempDir(), "test.sock")
	startMockRawDataServer(t, sock, payload)

	cli := &Client{
		dp:        newDataConnPool(sock, 32),
		dataPlane: "uds",
	}
	defer cli.dp.close()

	op := &Opened{c: cli, handle: 1}
	ctx := context.Background()

	// 1. Concurrent ReadAt with pooled connection reuse.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 256*1024+77)
			for iter := 0; iter < 5; iter++ {
				off := (id*1024 + iter*4096) % (len(payload) - len(buf))
				n, err := op.ReadAt(ctx, buf, int64(off))
				if err != nil {
					t.Errorf("worker %d iter %d ReadAt error: %v", id, iter, err)
					return
				}
				if n != len(buf) || !bytes.Equal(buf, payload[off:off+len(buf)]) {
					t.Errorf("worker %d iter %d data mismatch (n=%d)", id, iter, n)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	// 2. Reader with tiny irregular Read() buffers (137 bytes).
	obj := cli.Bucket("b").Object("ok")
	r, err := obj.NewRangeReader(ctx, 1000, 300000)
	if err != nil {
		t.Fatalf("NewRangeReader: %v", err)
	}
	if r.Attrs.Generation != 42 || r.Remain() != 300000 {
		t.Fatalf("unexpected attrs/remain: gen=%d remain=%d", r.Attrs.Generation, r.Remain())
	}
	var got bytes.Buffer
	tmp := make([]byte, 137)
	for {
		n, rerr := r.Read(tmp)
		if n > 0 {
			got.Write(tmp[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			t.Fatalf("Read: %v", rerr)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if r.Remain() != 0 {
		t.Fatalf("expected Remain()=0, got %d", r.Remain())
	}
	if !bytes.Equal(got.Bytes(), payload[1000:301000]) {
		t.Fatalf("Reader payload mismatch (got %d bytes)", got.Len())
	}

	// 3. Error mapping (404 and 412).
	if _, err := cli.Bucket("b").Object("missing").NewReader(ctx); !errors.Is(err, storage.ErrObjectNotExist) {
		t.Fatalf("expected ErrObjectNotExist, got %v", err)
	}
	if _, err := cli.Bucket("b").Object("precond").NewReader(ctx); err == nil {
		t.Fatalf("expected 412 error, got nil")
	} else {
		var gerr *googleapi.Error
		if !errors.As(err, &gerr) || gerr.Code != 412 {
			t.Fatalf("expected googleapi.Error 412, got %T %v", err, err)
		}
	}

	// 4. Context cancellation aborts blocked read promptly.
	cctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	slow := &Opened{c: cli, handle: 999}
	if _, err := slow.ReadAt(cctx, make([]byte, 1024), 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

func TestRawCodecMultiSegment(t *testing.T) {
	p1 := makePattern(4096)
	p2 := makePattern(3333)
	msg := &pb.ReadChunk{
		Data: [][]byte{p1, p2},
		Meta: &pb.ObjectMeta{Size: 7429, Generation: 99, ContentType: "text/plain"},
	}
	wire, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	// Slice wire bytes into deliberately awkward small chunks (including 1-byte cuts across varints).
	cuts := []int{1, 2, 1, 3, 5, 17, 500, 1, 1, 2000, 3, 4000}
	var slice mem.BufferSlice
	pos := 0
	for _, c := range cuts {
		if pos >= len(wire) {
			break
		}
		end := min(pos+c, len(wire))
		slice = append(slice, mem.SliceBuffer(wire[pos:end]))
		pos = end
	}
	if pos < len(wire) {
		slice = append(slice, mem.SliceBuffer(wire[pos:]))
	}

	rc := &rawChunk{}
	codec := rawCodec{}
	if err := codec.Unmarshal(slice, rc); err != nil {
		t.Fatalf("rawCodec.Unmarshal: %v", err)
	}
	defer rc.release()

	var joined bytes.Buffer
	for _, part := range rc.parts {
		joined.Write(part)
	}
	want := append(append([]byte{}, p1...), p2...)
	if !bytes.Equal(joined.Bytes(), want) {
		t.Fatalf("payload mismatch: got %d bytes, want %d", joined.Len(), len(want))
	}
	if rc.meta == nil || rc.meta.Size != 7429 || rc.meta.Generation != 99 || rc.meta.ContentType != "text/plain" {
		t.Fatalf("unexpected meta: %+v", rc.meta)
	}
}
