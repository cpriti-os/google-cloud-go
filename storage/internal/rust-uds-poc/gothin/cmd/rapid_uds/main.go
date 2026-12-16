// Command rapid_uds runs the exact same unified benchmark loop, timing, warmup,
// prewarm, concurrency, and flat RunResult JSON output as rapidbench, targeting
// udsthin.Client (gRPC over UDS to gcs-core-server).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/compute/metadata"
	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"
	"poc/gothin/udsthin"
)

const (
	mib          = 1 << 20
	opTimeout    = 120 * time.Second
	writeTimeout = 600 * time.Second
)

type bench struct {
	workload, mode, label                  string
	bucket, bucketLabel, project           string
	json, zonal                            bool
	threads, durationS, warmupS, listItems int
	grpcConns, udsConns, maxOps, prewarm   int
	objects, rangeSize, writeChunk         int
	objectSize, openSize                   int64
	objectName, prefix, jsonOut            string
	serverBin, socket                      string
	chunkSizeUDS                           uint
	dataPlane                              string
	udsWriteBuf                            int
	staticFlowControl                      bool
	shmLanes, shmSlots, shmSlotSize        int
	tokioWorkers                           int
	verifyData                             bool
	cpuProfile, mutexProfile, blockProfile string
	client                                 *udsthin.Client
	sidecarPID                             int
	bytesWritten                           atomic.Int64
	windowBytesWritten                     int64
}

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	log.SetPrefix("rapid_uds: ")
	fs := flag.NewFlagSet("rapid_uds", flag.ExitOnError)
	b := &bench{windowBytesWritten: -1}
	fs.StringVar(&b.workload, "workload", "", "open | read50x2x4 | random8k | read | write | list-objects | list-buckets")
	transport := fs.String("transport", "bidi", "bidi (gRPC) or json (HTTP)")
	fs.StringVar(&b.mode, "mode", "", "read50x2x4: concurrent or serial")
	fs.StringVar(&b.bucket, "bucket", "", "bucket")
	fs.StringVar(&b.bucketLabel, "bucket-label", "", "bucket label")
	fs.StringVar(&b.project, "project", "", "GCP project ID")
	fs.IntVar(&b.threads, "threads", 1, "workers")
	fs.IntVar(&b.durationS, "duration", 45, "measured window in seconds")
	fs.IntVar(&b.warmupS, "warmup", 15, "warm-up in seconds")
	fs.Int64Var(&b.objectSize, "object-size", 200*mib, "object size for read and write")
	fs.Int64Var(&b.openSize, "open-size", 200*mib, "open: object size")
	fs.IntVar(&b.rangeSize, "range-size", 64*mib, "read: bytes per read")
	fs.IntVar(&b.writeChunk, "write-chunk", 16*mib, "write: bytes per Write call")
	fs.IntVar(&b.listItems, "list-items", 100, "list-objects, list-buckets: page size")
	fs.StringVar(&b.label, "label", "uds", "configuration label")
	fs.StringVar(&b.objectName, "object", "", "source object name")
	fs.StringVar(&b.prefix, "prefix", "", "write, read (when --objects>1), list-objects prefix")
	fs.IntVar(&b.grpcConns, "grpc-conns", 192, "expected upstream gRPC subchannels (for metadata)")
	fs.IntVar(&b.udsConns, "uds-conns", 48, "local UDS connection pool size")
	fs.BoolVar(&b.zonal, "zonal", false, "zonal bucket")
	fs.IntVar(&b.maxOps, "max-ops", 0, "stop measured window after this many completed ops")
	fs.IntVar(&b.prewarm, "prewarm", 0, "parallel untimed Open calls before timed phase")
	fs.IntVar(&b.objects, "objects", 1, "read: number of distinct objects (<prefix>/obj-00.. when > 1)")
	fs.StringVar(&b.jsonOut, "json-out", "", "flat RunResult JSON array output for query_gcm.py")
	fs.StringVar(&b.serverBin, "server-bin", os.Getenv("GCS_CORE_SERVER"), "path to gcs-core-server")
	fs.StringVar(&b.socket, "socket", os.Getenv("UDS_SOCKET"), "UDS socket path")
	fs.UintVar(&b.chunkSizeUDS, "uds-chunk", 0, "ReadChunk / batch size in bytes over UDS (0 = server default)")
	fs.StringVar(&b.dataPlane, "data-plane", "auto", "bulk read data plane: auto | shm | uds | grpc")
	fs.IntVar(&b.udsWriteBuf, "uds-write-buf", 0, "gRPC UDS write coalescing buffer bytes (0 = default 512KiB, -1 = unbuffered)")
	fs.BoolVar(&b.staticFlowControl, "static-flow-control", false, "disable dynamic HTTP/2 BDP estimation on gRPC-UDS")
	fs.IntVar(&b.shmLanes, "shm-lanes", 256, "SHM pool concurrent lane count")
	fs.IntVar(&b.shmSlots, "shm-slots", 2, "SHM slots per lane")
	fs.IntVar(&b.shmSlotSize, "shm-slot-size", 4*mib, "SHM slot size in bytes")
	fs.IntVar(&b.tokioWorkers, "tokio-workers", 0, "Tokio worker thread count override (0 = default)")
	fs.BoolVar(&b.verifyData, "verify-data", false, "verify read bytes against expected deterministic ChaCha8 payload")
	fs.StringVar(&b.cpuProfile, "cpuprofile", "", "optional Go CPU pprof output path (measured window only)")
	fs.StringVar(&b.mutexProfile, "mutexprofile", "", "optional Go mutex pprof output path")
	fs.StringVar(&b.blockProfile, "blockprofile", "", "optional Go block pprof output path")
	fs.Parse(os.Args[1:])

	if b.workload == "" {
		log.Fatal("--workload is required")
	}
	if b.bucket == "" && b.workload != "list-buckets" {
		log.Fatal("--bucket is required")
	}
	b.json = *transport == "json"
	if b.bucketLabel == "" {
		b.bucketLabel = b.bucket
	}
	os.Setenv("GOOGLE_CLOUD_DISABLE_DIRECT_PATH", "true")

	ctx := context.Background()
	rt := udsthin.GRPC
	wt := udsthin.GRPC
	if b.json {
		rt = udsthin.JSON
		wt = udsthin.JSON
	}
	cli, err := udsthin.NewClient(ctx, udsthin.Options{
		Transport:         rt,
		WriteTransport:    wt,
		Conns:             b.udsConns,
		IdleSecs:          600,
		ServerBinary:      b.serverBin,
		Socket:            b.socket,
		ChunkSize:         uint32(b.chunkSizeUDS),
		ZeroCopyDecode:    true,
		DataPlane:         b.dataPlane,
		UDSWriteBuf:       b.udsWriteBuf,
		StaticFlowControl: b.staticFlowControl,
		ShmLanes:          b.shmLanes,
		ShmSlotsPerLane:   b.shmSlots,
		ShmSlotSize:       b.shmSlotSize,
		TokioWorkers:      b.tokioWorkers,
	})
	if err != nil {
		log.Fatalf("creating udsthin client: %v", err)
	}
	defer cli.Close()
	b.client = cli
	log.Printf("active data plane: %s (requested=%s)", cli.ActiveDataPlane(), b.dataPlane)
	if s := cli.Sidecar(); s != nil {
		b.sidecarPID = s.PID
	}

	if err := b.run(ctx); err != nil {
		log.Fatal(err)
	}
}

func (b *bench) run(ctx context.Context) error {
	switch b.workload {
	case "open":
		return b.runOpen(ctx)
	case "read50x2x4":
		return b.runRead50x2x4(ctx)
	case "random8k":
		return b.runRandom8k(ctx)
	case "read":
		return b.runRead(ctx)
	case "write":
		return b.runWrite(ctx)
	case "list-objects":
		return b.runListObjects(ctx)
	case "list-buckets":
		return b.runListBuckets(ctx)
	}
	return fmt.Errorf("unknown --workload=%s", b.workload)
}

type op func(ctx context.Context) (int64, error)

func (b *bench) objectOr(def string) string {
	if b.objectName != "" {
		return b.objectName
	}
	return def
}

type openedCloser struct {
	mu    sync.Mutex
	items []*udsthin.Opened
}

func (c *openedCloser) add(o *udsthin.Opened) {
	c.mu.Lock()
	c.items = append(c.items, o)
	c.mu.Unlock()
}

func (c *openedCloser) closeAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.items {
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = o.Close(cctx)
		cancel()
	}
	c.items = nil
}

func readRangeJSON(ctx context.Context, o *udsthin.ObjectHandle, off int64, buf []byte) (int64, error) {
	r, err := o.NewRangeReader(ctx, off, int64(len(buf)))
	if err != nil {
		return 0, err
	}
	n, err := io.ReadFull(r, buf)
	if cerr := r.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return 0, fmt.Errorf("read at %d: %d of %d bytes: %w", off, n, len(buf), err)
	}
	return int64(n), nil
}

func (b *bench) runOpen(ctx context.Context) error {
	o := b.client.Bucket(b.bucket).Object(b.objectOr("rapid-rerun/200MiB"))
	return b.runTimed(ctx, "OPEN", opTimeout, func(int) (op, error) {
		return func(opCtx context.Context) (int64, error) {
			sess, err := o.Open(opCtx)
			if err != nil {
				return 0, err
			}
			return 1, sess.Close(opCtx)
		}, nil
	}, nil)
}

func (b *bench) runRead50x2x4(ctx context.Context) error {
	const n, length, stride = 50, 2 * mib, 4 * mib
	if b.mode == "" {
		b.mode = "concurrent"
	}
	concurrent := b.mode == "concurrent"
	o := b.client.Bucket(b.bucket).Object(b.objectOr("rapid-rerun/200MiB"))
	name := "READ50X2X4_" + map[bool]string{true: "JSON", false: "BIDI"}[b.json] + "_" + strings.ToUpper(b.mode)
	var oc openedCloser
	return b.runTimed(ctx, name, opTimeout, func(int) (op, error) {
		var sess *udsthin.Opened
		if !b.json {
			var err error
			if sess, err = o.Open(ctx); err != nil {
				return nil, err
			}
			oc.add(sess)
		}
		bufs := make([][]byte, n)
		for i := range bufs {
			bufs[i] = make([]byte, length)
		}
		return func(opCtx context.Context) (int64, error) {
			if !concurrent {
				var total int64
				for i := range n {
					off := int64(i) * stride
					var got int64
					var err error
					if sess != nil {
						rn, rerr := sess.ReadAt(opCtx, bufs[i], off)
						got, err = int64(rn), rerr
					} else {
						got, err = readRangeJSON(opCtx, o, off, bufs[i])
					}
					if err != nil {
						return 0, err
					}
					total += got
				}
				return total, nil
			}
			var wg sync.WaitGroup
			got := make([]int64, n)
			errs := make([]error, n)
			for i := range n {
				off := int64(i) * stride
				wg.Add(1)
				go func() {
					defer wg.Done()
					if sess != nil {
						rn, rerr := sess.ReadAt(opCtx, bufs[i], off)
						got[i], errs[i] = int64(rn), rerr
					} else {
						got[i], errs[i] = readRangeJSON(opCtx, o, off, bufs[i])
					}
				}()
			}
			wg.Wait()
			if err := errors.Join(errs...); err != nil {
				return 0, err
			}
			var total int64
			for _, g := range got {
				total += g
			}
			return total, nil
		}, nil
	}, oc.closeAll)
}

func (b *bench) runRandom8k(ctx context.Context) error {
	const length = 8 << 10
	o := b.client.Bucket(b.bucket).Object(b.objectOr("rapid-rerun/100MiB"))
	slots := int64(100*mib) / length
	name := "RANDOM8K_" + map[bool]string{true: "JSON", false: "BIDI"}[b.json]
	var oc openedCloser
	return b.runTimed(ctx, name, opTimeout, func(thread int) (op, error) {
		var sess *udsthin.Opened
		if !b.json {
			var err error
			if sess, err = o.Open(ctx); err != nil {
				return nil, err
			}
			oc.add(sess)
		}
		rnd := rand.New(rand.NewPCG(uint64(thread), 8))
		buf := make([]byte, length)
		return func(opCtx context.Context) (int64, error) {
			off := rnd.Int64N(slots) * length
			if sess != nil {
				rn, err := sess.ReadAt(opCtx, buf, off)
				return int64(rn), err
			}
			return readRangeJSON(opCtx, o, off, buf)
		}, nil
	}, oc.closeAll)
}

func (b *bench) runRead(ctx context.Context) error {
	bkt := b.client.Bucket(b.bucket)
	var objs []*udsthin.ObjectHandle
	if b.objects > 1 {
		prefix := b.prefix
		if prefix == "" {
			prefix = "rapid-rerun"
		}
		for i := range b.objects {
			objs = append(objs, bkt.Object(fmt.Sprintf("%s/obj-%02d", prefix, i)))
		}
	} else {
		objs = append(objs, bkt.Object(b.objectOr("rapid-rerun/200MiB")))
	}
	ranges := b.objectSize / int64(b.rangeSize)
	if ranges < 1 {
		return fmt.Errorf("object-size %d is smaller than range-size %d", b.objectSize, b.rangeSize)
	}
	name := map[bool]string{true: "READ_JSON", false: "BIDI_READ"}[b.json]
	var expectedBlock []byte
	if b.verifyData {
		expectedBlock = make([]byte, mib)
		rand.NewChaCha8([32]byte{42}).Read(expectedBlock)
	}
	var oc openedCloser
	return b.runTimed(ctx, name, opTimeout, func(thread int) (op, error) {
		o := objs[thread%len(objs)]
		var sess *udsthin.Opened
		if !b.json {
			var err error
			if sess, err = o.Open(ctx); err != nil {
				return nil, err
			}
			oc.add(sess)
		}
		rnd := rand.New(rand.NewPCG(uint64(thread), 4))
		buf := make([]byte, b.rangeSize)
		return func(opCtx context.Context) (int64, error) {
			off := rnd.Int64N(ranges) * int64(b.rangeSize)
			var n int64
			var err error
			if sess != nil {
				var rn int
				rn, err = sess.ReadAt(opCtx, buf, off)
				n = int64(rn)
			} else {
				n, err = readRangeJSON(opCtx, o, off, buf)
			}
			if err == nil && expectedBlock != nil {
				// Spot-check start, middle, and end 4 KiB of the 64 MiB range against the 1 MiB repeated pattern.
				for _, pos := range []int{0, len(buf)/2 - 2048, len(buf) - 4096} {
					if pos >= 0 && pos+4096 <= len(buf) {
						boff := int((off + int64(pos)) % mib)
						if boff+4096 <= mib && string(buf[pos:pos+4096]) != string(expectedBlock[boff:boff+4096]) {
							return n, fmt.Errorf("data integrity mismatch at off=%d pos=%d", off, pos)
						}
					}
				}
			}
			return n, err
		}, nil
	}, oc.closeAll)
}

func randomPayload(size int64) []byte {
	block := make([]byte, mib)
	rand.NewChaCha8([32]byte{42}).Read(block)
	b := make([]byte, size)
	for off := 0; off < len(b); off += mib {
		copy(b[off:], block)
	}
	return b
}

func (b *bench) runWrite(ctx context.Context) error {
	payload := randomPayload(b.objectSize)
	prefix := b.prefix
	if prefix == "" {
		prefix = "rapid-rerun/write-uds/"
	}
	bkt := b.client.Bucket(b.bucket)
	name := map[bool]string{true: "WRITE_JSON", false: "BIDI_APPENDABLE_WRITE"}[b.json]
	return b.runTimed(ctx, name, writeTimeout, func(thread int) (op, error) {
		var seq int
		return func(opCtx context.Context) (int64, error) {
			obj := bkt.Object(fmt.Sprintf("%s%d-%d", prefix, thread, seq%4))
			seq++
			w := obj.NewWriter(opCtx)
			if !b.json {
				w.Append, w.FinalizeOnClose = true, true
			}
			for off := 0; off < len(payload); off += b.writeChunk {
				n, err := w.Write(payload[off:min(off+b.writeChunk, len(payload))])
				b.bytesWritten.Add(int64(n))
				if err != nil {
					_ = w.Close()
					return 0, err
				}
			}
			if err := w.Close(); err != nil {
				return 0, err
			}
			return int64(len(payload)), nil
		}, nil
	}, nil)
}

func (b *bench) runListObjects(ctx context.Context) error {
	prefix := b.prefix
	if prefix == "" {
		prefix = "rapid-rerun/list/"
	}
	bkt := b.client.Bucket(b.bucket)
	return b.runTimed(ctx, "LIST_OBJECTS", opTimeout, func(int) (op, error) {
		return func(opCtx context.Context) (int64, error) {
			var page []*storage.ObjectAttrs
			if _, err := iterator.NewPager(bkt.Objects(opCtx, &storage.Query{Prefix: prefix}), b.listItems, "").NextPage(&page); err != nil {
				return 0, err
			}
			if len(page) != b.listItems {
				return 0, fmt.Errorf("listed %d objects, expected %d", len(page), b.listItems)
			}
			return int64(len(page)), nil
		}, nil
	}, nil)
}

func (b *bench) runListBuckets(ctx context.Context) error {
	project := b.project
	if project == "" && metadata.OnGCE() {
		project, _ = metadata.ProjectIDWithContext(ctx)
	}
	if project == "" {
		return errors.New("--project is required off GCE")
	}
	return b.runTimed(ctx, "LIST_BUCKETS", opTimeout, func(int) (op, error) {
		return func(opCtx context.Context) (int64, error) {
			var page []*storage.BucketAttrs
			if _, err := iterator.NewPager(b.client.Buckets(opCtx, project), b.listItems, "").NextPage(&page); err != nil {
				return 0, err
			}
			return int64(len(page)), nil
		}, nil
	}, nil)
}

func (b *bench) prewarmSubchannels(ctx context.Context) {
	if b.prewarm <= 0 || b.json || b.bucket == "" {
		return
	}
	o := b.client.Bucket(b.bucket).Object(b.objectOr("rapid-rerun/200MiB"))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 32)
	for range b.prewarm {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			octx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			if sess, err := o.Open(octx); err == nil {
				_ = sess.Close(octx)
			}
		}()
	}
	wg.Wait()
}

type opLog struct {
	end, lat, amount []int64
	errors           int64
	firstErr         string
}

func (b *bench) runTimed(ctx context.Context, name string, timeout time.Duration, factory func(thread int) (op, error), after func()) error {
	b.prewarmSubchannels(ctx)
	logs := make([]*opLog, b.threads)
	var stop atomic.Bool
	stopCh := make(chan struct{})
	var stopOnce sync.Once
	triggerStop := func() {
		stop.Store(true)
		stopOnce.Do(func() { close(stopCh) })
	}
	var measuredDone atomic.Int64
	var inMeasured atomic.Bool
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	var t0 time.Time
	for t := range b.threads {
		logs[t] = &opLog{}
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			l := logs[t]
			fn, err := factory(t)
			ready.Done()
			if err != nil {
				l.errors++
				l.firstErr = "setup: " + err.Error()
				log.Printf("worker %d setup: %v", t, err)
				return
			}
			<-start
			for !stop.Load() {
				s := time.Now()
				octx, cancel := context.WithTimeout(ctx, timeout)
				amount, err := fn(octx)
				cancel()
				e := time.Now()
				if err != nil {
					l.errors++
					if l.firstErr == "" {
						l.firstErr = err.Error()
						log.Printf("worker %d: %v", t, err)
					}
					time.Sleep(10 * time.Millisecond)
					continue
				}
				l.end = append(l.end, int64(e.Sub(t0)))
				l.lat = append(l.lat, int64(e.Sub(s)))
				l.amount = append(l.amount, amount)
				if b.maxOps > 0 && inMeasured.Load() {
					if measuredDone.Add(1) >= int64(b.maxOps) {
						triggerStop()
						return
					}
				}
			}
		}()
	}
	ready.Wait()
	t0 = time.Now()
	close(start)
	log.Printf("%s on uds: %d workers, %d s warm-up + %d s measured (maxOps=%d)", name, b.threads, b.warmupS, b.durationS, b.maxOps)
	time.Sleep(time.Duration(b.warmupS) * time.Second)
	measureStart := time.Now()
	inMeasured.Store(true)
	var cpuProfFile *os.File
	if b.cpuProfile != "" {
		if f, err := os.Create(b.cpuProfile); err == nil {
			cpuProfFile = f
			_ = pprof.StartCPUProfile(f)
		}
	}
	if b.mutexProfile != "" {
		runtime.SetMutexProfileFraction(10)
	}
	if b.blockProfile != "" {
		runtime.SetBlockProfileRate(10000)
	}
	goUser0, goSys0, sideUser0, sideSys0 := b.cpuSplit(ctx)
	cpuStart := goUser0 + goSys0 + sideUser0 + sideSys0
	vmIdle0, vmTot0 := vmProcStat()
	peakMemPct := vmMemUsedPct()
	writtenStart := b.bytesWritten.Load()
	tcpStart4, tcpStart6 := established443Split(b.sidecarPID)
	tcpMid4, tcpMid6 := tcpStart4, tcpStart6
	if b.maxOps > 0 {
		ticker := time.NewTicker(250 * time.Millisecond)
		for !stop.Load() {
			select {
			case <-stopCh:
			case <-ticker.C:
				if mp := vmMemUsedPct(); mp > peakMemPct {
					peakMemPct = mp
				}
				t4, t6 := established443Split(b.sidecarPID)
				tcpMid4 = max(tcpMid4, t4)
				tcpMid6 = max(tcpMid6, t6)
				if time.Since(measureStart) > 10*time.Minute {
					triggerStop()
				}
			}
		}
		ticker.Stop()
	} else {
		mid := measureStart.Add(time.Duration(b.durationS) * time.Second / 2)
		endAt := measureStart.Add(time.Duration(b.durationS) * time.Second)
		ticker := time.NewTicker(1 * time.Second)
		sampledMid := false
		for time.Now().Before(endAt) {
			<-ticker.C
			if mp := vmMemUsedPct(); mp > peakMemPct {
				peakMemPct = mp
			}
			if !sampledMid && !time.Now().Before(mid) {
				tcpMid4, tcpMid6 = established443Split(b.sidecarPID)
				sampledMid = true
			}
		}
		ticker.Stop()
		if !sampledMid {
			tcpMid4, tcpMid6 = established443Split(b.sidecarPID)
		}
	}
	measureEnd := time.Now()
	if cpuProfFile != nil {
		pprof.StopCPUProfile()
		_ = cpuProfFile.Close()
	}
	if b.mutexProfile != "" {
		if f, err := os.Create(b.mutexProfile); err == nil {
			_ = pprof.Lookup("mutex").WriteTo(f, 0)
			_ = f.Close()
		}
	}
	if b.blockProfile != "" {
		if f, err := os.Create(b.blockProfile); err == nil {
			_ = pprof.Lookup("block").WriteTo(f, 0)
			_ = f.Close()
		}
	}
	vmIdle1, vmTot1 := vmProcStat()
	vmCPUPct := 0.0
	if vmTot1 > vmTot0 {
		vmCPUPct = float64((vmTot1-vmTot0)-(vmIdle1-vmIdle0)) / float64(vmTot1-vmTot0) * 100.0
	}
	writtenEnd := b.bytesWritten.Load()
	tcpEnd4, tcpEnd6 := established443Split(b.sidecarPID)
	secs := measureEnd.Sub(measureStart).Seconds()
	goUser1, goSys1, sideUser1, sideSys1 := b.cpuSplit(ctx)
	cpuEnd := goUser1 + goSys1 + sideUser1 + sideSys1
	cpuPct := 100 * (cpuEnd - cpuStart) / secs / float64(runtime.NumCPU())
	goUserPct := 100 * (goUser1 - goUser0) / secs / float64(runtime.NumCPU())
	goSysPct := 100 * (goSys1 - goSys0) / secs / float64(runtime.NumCPU())
	sideUserPct := 100 * (sideUser1 - sideUser0) / secs / float64(runtime.NumCPU())
	sideSysPct := 100 * (sideSys1 - sideSys0) / secs / float64(runtime.NumCPU())
	triggerStop()
	done.Wait()
	if after != nil {
		after()
	}
	if name == "BIDI_APPENDABLE_WRITE" || name == "WRITE_JSON" {
		b.windowBytesWritten = writtenEnd - writtenStart
	}

	mStart := int64(measureStart.Sub(t0))
	mEnd := int64(measureEnd.Sub(t0))
	var lat []int64
	var amount, errorsN int64
	firstErr := ""
	for _, l := range logs {
		errorsN += l.errors
		if firstErr == "" {
			firstErr = l.firstErr
		}
		for i := range l.end {
			if l.end[i] >= mStart && l.end[i] <= mEnd {
				lat = append(lat, l.lat[i])
				amount += l.amount[i]
			}
		}
	}
	slices.Sort(lat)
	maxLat, meanLat := 0.0, 0.0
	if len(lat) > 0 {
		maxLat = float64(lat[len(lat)-1]) / 1e6
		var sum float64
		for _, v := range lat {
			sum += float64(v)
		}
		meanLat = sum / float64(len(lat)) / 1e6
	}
	isList := strings.HasPrefix(name, "LIST") || strings.HasPrefix(name, "OPEN")
	bytesMoved := amount
	if b.windowBytesWritten >= 0 {
		bytesMoved = b.windowBytesWritten
	}
	if isList {
		bytesMoved = 0
	}
	_, _, sidePeakMiB, _, _ := b.client.SidecarStats(ctx, false)
	rec := map[string]any{
		"backend":           "uds",
		"sli":               name,
		"bucket":            b.bucket,
		"start_utc":         measureStart.UTC().Format(time.RFC3339Nano),
		"end_utc":           measureEnd.UTC().Format(time.RFC3339Nano),
		"wall_sec":          secs,
		"ops":               len(lat),
		"errors":            errorsN,
		"first_error":       firstErr,
		"bytes_moved":       bytesMoved,
		"p50_ms":            pct(lat, 50),
		"p90_ms":            pct(lat, 90),
		"p99_ms":            pct(lat, 99),
		"max_ms":            maxLat,
		"mean_ms":           meanLat,
		"throughput_MBps":   float64(bytesMoved) / secs / 1e6,
		"throughput_MiBps":  float64(bytesMoved) / secs / float64(mib),
		"ops_per_sec":       float64(len(lat)) / secs,
		"proc_cpu_pct":      cpuPct,
		"go_user_cpu_pct":   goUserPct,
		"go_sys_cpu_pct":    goSysPct,
		"side_user_cpu_pct": sideUserPct,
		"side_sys_cpu_pct":  sideSysPct,
		"proc_peak_mib":     float64(procStatusKB("VmHWM"))/1024 + sidePeakMiB,
		"vm_cpu_pct":        vmCPUPct,
		"vm_peak_mem_pct":   peakMemPct,
		"tcp_443_ipv4":      max(tcpStart4, max(tcpMid4, tcpEnd4)),
		"tcp_443_ipv6":      max(tcpStart6, max(tcpMid6, tcpEnd6)),
		"conn_config": map[string]any{
			"engine":        "uds",
			"data_plane":    b.client.ActiveDataPlane(),
			"transport":     map[bool]string{true: "json", false: "grpc"}[b.json],
			"grpc_conns":    b.grpcConns,
			"uds_conns":     b.udsConns,
			"uds_chunk":     b.chunkSizeUDS,
			"uds_write_buf": b.udsWriteBuf,
			"shm_slot_size": b.shmSlotSize,
			"shm_slots":     b.shmSlots,
			"directpath":    false,
			"mrd":           !b.json,
		},
	}
	out, _ := json.MarshalIndent([]map[string]any{rec}, "", "  ")
	if b.jsonOut != "" {
		_ = os.MkdirAll(filepath.Dir(b.jsonOut), 0o755)
		if err := os.WriteFile(b.jsonOut, out, 0o644); err != nil {
			return err
		}
	}
	fmt.Println(string(out))
	return nil
}

func (b *bench) cpuSplit(ctx context.Context) (goUser, goSys, sideUser, sideSys float64) {
	goUser, goSys = selfCPUSplit()
	if b.sidecarPID > 0 {
		if raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", b.sidecarPID)); err == nil {
			s := string(raw)
			if i := strings.LastIndex(s, ")"); i >= 0 && i+2 < len(s) {
				f := strings.Fields(s[i+2:])
				if len(f) > 12 {
					ut, _ := strconv.ParseFloat(f[11], 64)
					st, _ := strconv.ParseFloat(f[12], 64)
					sideUser = ut / 100.0 // USER_HZ=100 on Linux
					sideSys = st / 100.0
					return
				}
			}
		}
	}
	sc, _, _, _, _ := b.client.SidecarStats(ctx, false)
	sideUser = sc
	return
}

func (b *bench) cpuSecondsTotal(ctx context.Context) float64 {
	gu, gs, su, ss := b.cpuSplit(ctx)
	return gu + gs + su + ss
}

func pct(sorted []int64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	return float64(sorted[max(0, min(len(sorted)-1, i))]) / 1e6
}

func procStatusKB(key string) int64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, key+":"); ok {
			if f := strings.Fields(v); len(f) > 0 {
				n, _ := strconv.ParseInt(f[0], 10, 64)
				return n
			}
		}
	}
	return 0
}

func vmProcStat() (idle, total uint64) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0
	}
	fields := strings.Fields(strings.SplitN(string(b), "\n", 2)[0])
	if len(fields) < 5 {
		return 0, 0
	}
	for i := 1; i < len(fields); i++ {
		v, _ := strconv.ParseUint(fields[i], 10, 64)
		total += v
		if i == 4 || i == 5 {
			idle += v
		}
	}
	return idle, total
}

func vmMemUsedPct() float64 {
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	var total, avail uint64
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "MemTotal:") {
			fmt.Sscanf(line, "MemTotal: %d", &total)
		} else if strings.HasPrefix(line, "MemAvailable:") {
			fmt.Sscanf(line, "MemAvailable: %d", &avail)
		}
	}
	if total == 0 {
		return 0
	}
	return float64(total-avail) / float64(total) * 100.0
}

func established443Split(extraPID int) (v4, v6 int) {
	mine := map[string]bool{}
	dirs := []string{"/proc/self/fd"}
	if extraPID > 0 {
		dirs = append(dirs, fmt.Sprintf("/proc/%d/fd", extraPID))
	}
	for _, dir := range dirs {
		fds, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, fd := range fds {
			if t, err := os.Readlink(filepath.Join(dir, fd.Name())); err == nil && strings.HasPrefix(t, "socket:[") {
				mine[strings.TrimSuffix(strings.TrimPrefix(t, "socket:["), "]")] = true
			}
		}
	}
	count := func(path string) int {
		b, err := os.ReadFile(path)
		if err != nil {
			return 0
		}
		n := 0
		for _, line := range strings.Split(string(b), "\n") {
			if c := strings.Fields(line); len(c) > 9 && strings.HasSuffix(c[2], ":01BB") && c[3] == "01" && mine[c[9]] {
				n++
			}
		}
		return n
	}
	return count("/proc/net/tcp"), count("/proc/net/tcp6")
}
