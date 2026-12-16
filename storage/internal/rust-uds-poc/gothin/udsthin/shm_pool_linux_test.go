//go:build linux

package udsthin

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"sync"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
	pb "poc/gothin/udsthin/gcscorepb"
)

func startMockShmDataServer(t *testing.T, sock string, payload []byte) {
	t.Helper()
	dpPath := sock + ".data"
	ln, err := net.Listen("unix", dpPath)
	if err != nil {
		t.Fatalf("listen %s: %v", dpPath, err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var mu sync.Mutex
	type mockPool struct {
		mem          []byte
		fd           int
		slotsPerLane int
		slotSize     int
	}
	pools := map[uint64]*mockPool{}
	var nextID uint64 = 1

	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, p := range pools {
			_ = syscall.Munmap(p.mem)
			_ = syscall.Close(p.fd)
		}
	})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			uc := conn.(*net.UnixConn)
			go func() {
				defer uc.Close()
				for {
					var first [1]byte
					var op byte
					for {
						if _, err := io.ReadFull(uc, first[:]); err != nil {
							return
						}
						if first[0] == dpCtrlAck {
							continue
						}
						if first[0] == dpCtrlCancel {
							_ = writeFrame(uc, dpFrameCancelAck, 0, nil)
							continue
						}
						op = first[0]
						break
					}
					var rest [5]byte
					if _, err := io.ReadFull(uc, rest[:]); err != nil {
						return
					}
					plen := binary.LittleEndian.Uint32(rest[1:5])
					req := make([]byte, plen)
					if _, err := io.ReadFull(uc, req); err != nil {
						return
					}
					switch op {
					case dpOpAllocShmPool:
						lanes := int(binary.LittleEndian.Uint32(req[0:4]))
						slots := int(binary.LittleEndian.Uint32(req[4:8]))
						slotSz := int(binary.LittleEndian.Uint32(req[8:12]))
						total := lanes * slots * slotSz
						fd, err := unix.MemfdCreate("mock-shm", unix.MFD_CLOEXEC)
						if err != nil {
							return
						}
						if err := syscall.Ftruncate(fd, int64(total)); err != nil {
							_ = syscall.Close(fd)
							return
						}
						mem, err := syscall.Mmap(fd, 0, total, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
						if err != nil {
							_ = syscall.Close(fd)
							return
						}
						mu.Lock()
						id := nextID
						nextID++
						pools[id] = &mockPool{mem: mem, fd: fd, slotsPerLane: slots, slotSize: slotSz}
						mu.Unlock()
						reply := make([]byte, 24)
						binary.LittleEndian.PutUint32(reply[0:4], 0)
						binary.LittleEndian.PutUint64(reply[4:12], id)
						binary.LittleEndian.PutUint64(reply[12:20], uint64(total))
						binary.LittleEndian.PutUint32(reply[20:24], uint32(slotSz))
						oob := syscall.UnixRights(fd)
						if _, _, err := uc.WriteMsgUnix(reply, oob, nil); err != nil {
							return
						}
						var dummy [1]byte
						_, _ = uc.Read(dummy[:])
						return

					case dpOpReadRangeRaw:
						off := int(int64(binary.LittleEndian.Uint64(req[8:16])))
						length := int(int64(binary.LittleEndian.Uint64(req[16:24])))
						slice := payload[off:min(off+length, len(payload))]
						if err := writeFrame(uc, dpFrameRawDataEOF, 0, slice); err != nil {
							return
						}

					case dpOpReadRangeShm, dpOpReadObjectShm:
						var off, length int
						var poolID uint64
						var laneID int
						if op == dpOpReadRangeShm {
							off = int(int64(binary.LittleEndian.Uint64(req[8:16])))
							length = int(int64(binary.LittleEndian.Uint64(req[16:24])))
							poolID = binary.LittleEndian.Uint64(req[24:32])
							laneID = int(binary.LittleEndian.Uint32(req[32:36]))
						} else {
							off = int(int64(binary.LittleEndian.Uint64(req[0:8])))
							length = int(int64(binary.LittleEndian.Uint64(req[8:16])))
							poolID = binary.LittleEndian.Uint64(req[44:52])
							laneID = int(binary.LittleEndian.Uint32(req[52:56]))
							metaBytes, _ := proto.Marshal(&pb.ObjectMeta{Size: int64(len(payload)), Generation: 77})
							if err := writeFrame(uc, dpFrameMeta, 0, metaBytes); err != nil {
								return
							}
						}
						mu.Lock()
						mp := pools[poolID]
						mu.Unlock()
						end := len(payload)
						if length >= 0 {
							end = min(off+length, len(payload))
						}
						slice := payload[off:end]
						freeSlots := mp.slotsPerLane
						curSlot := 0
						cancelled := false
						for pos := 0; pos < len(slice); {
							for freeSlots == 0 {
								var ack [1]byte
								if _, err := io.ReadFull(uc, ack[:]); err != nil {
									return
								}
								if ack[0] == dpCtrlAck {
									freeSlots++
								} else if ack[0] == dpCtrlCancel {
									_ = writeFrame(uc, dpFrameCancelAck, 0, nil)
									cancelled = true
									break
								}
							}
							if cancelled {
								break
							}
							take := min(mp.slotSize, len(slice)-pos)
							dstOff := (laneID*mp.slotsPerLane + curSlot) * mp.slotSize
							copy(mp.mem[dstOff:dstOff+take], slice[pos:pos+take])
							pos += take
							ft := dpFrameShmData
							if pos == len(slice) {
								ft = dpFrameShmDataEOF
							}
							var fhdr [8]byte
							fhdr[0] = ft
							fhdr[1] = byte(curSlot)
							binary.LittleEndian.PutUint32(fhdr[4:8], uint32(take))
							if err := writeFull(uc, fhdr[:]); err != nil {
								return
							}
							freeSlots--
							curSlot = (curSlot + 1) % mp.slotsPerLane
						}
					}
				}
			}()
		}
	}()
}

func TestShmPoolPipelinedReadsCancelAndFallback(t *testing.T) {
	payload := makePattern(1024*1024 + 9876)
	sock := filepath.Join(t.TempDir(), "shm.sock")
	startMockShmDataServer(t, sock, payload)

	ctx := context.Background()
	dp := newDataConnPool(sock, 32)
	defer dp.close()
	// Small pool (4 lanes x 2 slots x 64 KiB) forces 16+ slot wrap-arounds AND tests fallback when >4 goroutines run!
	sp, err := openShmPool(ctx, dp.addr, 4, 2, 64*1024)
	if err != nil {
		t.Fatalf("openShmPool: %v", err)
	}
	defer sp.close()

	cli := &Client{dp: dp, shmPool: sp, dataPlane: "shm"}
	op := &Opened{c: cli, handle: 1}

	// 1. High concurrency (12 workers > 4 SHM lanes) exercises both SHM wrap-around and Raw UDS fallback.
	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 512*1024+123)
			for iter := 0; iter < 6; iter++ {
				off := (id*4096 + iter*1024) % (len(payload) - len(buf))
				n, err := op.ReadAt(ctx, buf, int64(off))
				if err != nil {
					t.Errorf("worker %d iter %d ReadAt: %v", id, iter, err)
					return
				}
				if n != len(buf) || !bytes.Equal(buf, payload[off:off+len(buf)]) {
					t.Errorf("worker %d iter %d mismatch", id, iter)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	// 2. Streaming Reader over SHM with tiny 333-byte reads + full drain.
	obj := cli.Bucket("b").Object("big")
	r, err := obj.NewRangeReader(ctx, 500, 400000)
	if err != nil {
		t.Fatalf("NewRangeReader shm: %v", err)
	}
	var got bytes.Buffer
	tmp := make([]byte, 333)
	for {
		n, rerr := r.Read(tmp)
		if n > 0 {
			got.Write(tmp[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			t.Fatalf("Read shm: %v", rerr)
		}
	}
	_ = r.Close()
	if !bytes.Equal(got.Bytes(), payload[500:400500]) {
		t.Fatalf("SHM Reader payload mismatch (got %d)", got.Len())
	}

	// 3. Early Close() mid-stream exercises CTRL_CANCEL -> FRAME_CANCEL_ACK and lane reuse.
	r2, err := obj.NewRangeReader(ctx, 0, int64(len(payload)))
	if err != nil {
		t.Fatalf("NewRangeReader early close: %v", err)
	}
	head := make([]byte, 1000)
	if _, err := io.ReadFull(r2, head); err != nil {
		t.Fatalf("ReadFull head: %v", err)
	}
	if !bytes.Equal(head, payload[:1000]) {
		t.Fatalf("head mismatch")
	}
	if err := r2.Close(); err != nil {
		t.Fatalf("Close early: %v", err)
	}

	// Verify all 4 lanes are still healthy & reusable after early close!
	for i := 0; i < 8; i++ {
		buf := make([]byte, 200*1024)
		if n, err := op.ReadAt(ctx, buf, 1024); err != nil || n != len(buf) || !bytes.Equal(buf, payload[1024:1024+len(buf)]) {
			t.Fatalf("post-cancel read %d failed: n=%d err=%v", i, n, err)
		}
	}
}
