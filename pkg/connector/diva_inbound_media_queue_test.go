package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/highesttt/matrix-line-messenger/pkg/connector/handlers"
	"github.com/highesttt/matrix-line-messenger/pkg/line"
)

// AI_EXC #558 (ServerB docs/03-1 §6, 2026-12-10): a driver posted three
// screenshots within 0.4 s; with two download slots the third went on as
// descriptor only and the rebate check missed a 370 transfer. Media now waits
// in line for a slot (up to divaInboundMediaQueueWait) and a failed download
// is retried.

func setDIVAMediaQueueWait(t *testing.T, wait time.Duration) {
	t.Helper()
	old := divaInboundMediaQueueWait
	divaInboundMediaQueueWait = wait
	t.Cleanup(func() { divaInboundMediaQueueWait = old })
}

func setDIVAMediaRetryDelays(t *testing.T, delays ...time.Duration) {
	t.Helper()
	old := divaInboundMediaRetryDelays
	divaInboundMediaRetryDelays = delays
	t.Cleanup(func() { divaInboundMediaRetryDelays = old })
}

func sendDIVALiveImage(lc *LineClient, id string) {
	lc.handleDIVAInbound(divaInboundImageMessage(id), "cgroup", `{"keyMaterial":"secret-key"}`, false,
		int(OpReceiveMessage), divaOriginLive)
}

func TestDIVAInboundFourImagesAtOnceAllKeepMedia(t *testing.T) {
	received := startDIVAInboundMediaWorker(t)
	lc := newDIVAV2TestClient(io.Discard)
	release := make(chan struct{})
	var inFlight, maxInFlight, calls atomic.Int32

	oldPrepare := divaPrepareInboundMedia
	divaPrepareInboundMedia = func(_ *LineClient, ctx context.Context, _ handlers.MediaKind, msg line.Message, _ string) (*divaInboundMedia, error) {
		calls.Add(1)
		now := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			old := maxInFlight.Load()
			if now <= old || maxInFlight.CompareAndSwap(old, now) {
				break
			}
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &divaInboundMedia{Data: []byte("\x89PNG\r\n\x1a\n" + msg.ID), MimeType: "image/png", FileName: "car.png"}, nil
	}
	t.Cleanup(func() { divaPrepareInboundMedia = oldPrepare })

	for i := 0; i < 4; i++ {
		sendDIVALiveImage(lc, fmt.Sprintf("60000000000000030%d", i))
	}
	deadline := time.Now().Add(2 * time.Second)
	for inFlight.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := inFlight.Load(); got != 3 {
		t.Fatalf("downloads in flight = %d, want 3", got)
	}
	time.Sleep(100 * time.Millisecond)
	if got := calls.Load(); got != 3 {
		t.Fatalf("fourth image should wait in line: loader calls = %d, want 3", got)
	}
	close(release)

	for i := 0; i < 4; i++ {
		got := receiveDIVAInbound(t, received)
		if !strings.HasPrefix(got.contentType, "multipart/form-data") || len(got.media) == 0 {
			t.Fatalf("image %d contentType=%q media=%d, want multipart with media", i, got.contentType, len(got.media))
		}
	}
	if got := maxInFlight.Load(); got != 3 {
		t.Fatalf("max downloads at once = %d, want 3", got)
	}
}

func TestDIVAInboundMediaQueueTimeoutSendsDescriptorOnly(t *testing.T) {
	received := startDIVAInboundMediaWorker(t)
	logs := &divaSyncBuffer{}
	lc := newDIVAV2TestClient(logs)
	setDIVAMediaQueueWait(t, 50*time.Millisecond)
	var calls atomic.Int32

	oldPrepare := divaPrepareInboundMedia
	divaPrepareInboundMedia = func(_ *LineClient, _ context.Context, _ handlers.MediaKind, _ line.Message, _ string) (*divaInboundMedia, error) {
		calls.Add(1)
		return &divaInboundMedia{Data: []byte("\x89PNG\r\n\x1a\n"), MimeType: "image/png", FileName: "car.png"}, nil
	}
	t.Cleanup(func() { divaPrepareInboundMedia = oldPrepare })

	// Every slot busy for longer than the queue wait.
	for i := 0; i < divaInboundMediaMaxConcurrent; i++ {
		divaInboundMediaSem <- struct{}{}
	}
	t.Cleanup(func() {
		for i := 0; i < divaInboundMediaMaxConcurrent; i++ {
			<-divaInboundMediaSem
		}
	})

	sendDIVALiveImage(lc, "600000000000000310")

	got := receiveDIVAInbound(t, received)
	if got.contentType != "application/json" || len(got.media) != 0 {
		t.Fatalf("contentType=%q media=%d, want descriptor-only JSON", got.contentType, len(got.media))
	}
	if calls.Load() != 0 {
		t.Fatalf("loader calls = %d, want 0", calls.Load())
	}
	if !strings.Contains(logs.String(), "queue wait timed out") {
		t.Fatalf("queue timeout not logged: %s", logs.String())
	}
}

func TestDIVAInboundMediaRetriesTransientFailure(t *testing.T) {
	received := startDIVAInboundMediaWorker(t)
	lc := newDIVAV2TestClient(io.Discard)
	setDIVAMediaRetryDelays(t, 10*time.Millisecond, 10*time.Millisecond)
	var calls atomic.Int32

	oldPrepare := divaPrepareInboundMedia
	divaPrepareInboundMedia = func(_ *LineClient, _ context.Context, _ handlers.MediaKind, _ line.Message, _ string) (*divaInboundMedia, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("OBS download request failed: connection reset")
		}
		return &divaInboundMedia{Data: []byte("\x89PNG\r\n\x1a\nretry"), MimeType: "image/png", FileName: "car.png"}, nil
	}
	t.Cleanup(func() { divaPrepareInboundMedia = oldPrepare })

	sendDIVALiveImage(lc, "600000000000000320")

	got := receiveDIVAInbound(t, received)
	if !strings.HasPrefix(got.contentType, "multipart/form-data") || string(got.media) != "\x89PNG\r\n\x1a\nretry" {
		t.Fatalf("contentType=%q media=%q, want retried multipart", got.contentType, got.media)
	}
	if calls.Load() != 2 {
		t.Fatalf("loader calls = %d, want 2", calls.Load())
	}
}

func TestDIVAInboundMediaPermanentFailureNotRetried(t *testing.T) {
	received := startDIVAInboundMediaWorker(t)
	lc := newDIVAV2TestClient(io.Discard)
	setDIVAMediaRetryDelays(t, 10*time.Millisecond, 10*time.Millisecond)
	var calls atomic.Int32

	oldPrepare := divaPrepareInboundMedia
	divaPrepareInboundMedia = func(_ *LineClient, _ context.Context, _ handlers.MediaKind, _ line.Message, _ string) (*divaInboundMedia, error) {
		calls.Add(1)
		return nil, divaMediaPermanent(errors.New("LINE image size 99 exceeds DIVA media limit 10"))
	}
	t.Cleanup(func() { divaPrepareInboundMedia = oldPrepare })

	sendDIVALiveImage(lc, "600000000000000330")

	got := receiveDIVAInbound(t, received)
	if got.contentType != "application/json" || len(got.media) != 0 {
		t.Fatalf("contentType=%q media=%d, want descriptor-only JSON", got.contentType, len(got.media))
	}
	time.Sleep(50 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("loader calls = %d, want 1 (permanent error is not retried)", calls.Load())
	}
}

func TestLoadDIVAInboundMediaGivesUpAfterRetries(t *testing.T) {
	setDIVAMediaRetryDelays(t, time.Millisecond, time.Millisecond)
	calls := 0
	media, attempts, err := loadDIVAInboundMedia(context.Background(), func(context.Context) (*divaInboundMedia, error) {
		calls++
		return nil, errors.New("OBS download failed (500): busy")
	})
	if media != nil || err == nil || attempts != 3 || calls != 3 {
		t.Fatalf("media=%v err=%v attempts=%d calls=%d, want nil/error/3/3", media, err, attempts, calls)
	}
}
