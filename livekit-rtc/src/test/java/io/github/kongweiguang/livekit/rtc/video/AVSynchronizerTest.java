/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioTestSupport;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureAudioFrameCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureAudioFrameResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceType;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class AVSynchronizerTest {

    private static final long AUDIO_HANDLE = 5401L;
    private static final long VIDEO_HANDLE = 5402L;

    private VideoTestFakeTransport fake;
    private FfiRuntime runtime;
    private AudioSource audioSource;
    private VideoSource videoSource;
    private AVSynchronizer sync;

    @BeforeEach
    void setUp() {
        fake = new VideoTestFakeTransport();
        fake.trackHandle(AUDIO_HANDLE);
        fake.trackHandle(VIDEO_HANDLE);
        fake.requestHandler = this::defaultResponse;
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        audioSource = AudioTestSupport.source(runtime, 48_000, 1, 1000);
        videoSource = new VideoSource(runtime, 4, 3);
    }

    @AfterEach
    void tearDown() {
        if (sync != null) {
            sync.close();
        }
        if (videoSource != null) {
            videoSource.close();
        }
        if (audioSource != null) {
            audioSource.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.liveHandles).as("leaked mock handles").isEmpty();
        assertThat(fake.dropsAfterDispose).as("drops after dispose").isEmpty();
        assertThat(fake.openBufferCount()).as("unclosed native buffers").isZero();
        assertThat(fake.allDrops).doesNotHaveDuplicates();
    }

    @Test
    void captureAudioDelegatesAndVideoPacingCapturesInOrderWithActualFps() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        // Audio capture delegates to AudioSource and resolves on its native callback.
        AudioFrame audio = AudioFrame.fromPcm16(new short[] {1, 2, 3}, 48_000, 1);
        CompletableFuture<Void> audioFuture = sync.captureAudio(audio);
        assertThat(audioFuture.isDone()).isFalse();
        var captureAudio = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame();
        assertThat(captureAudio.getSourceHandle()).isEqualTo(AUDIO_HANDLE);
        assertThat(captureAudio.getBuffer().getSampleRate()).isEqualTo(48_000);
        assertThat(captureAudio.getBuffer().getSamplesPerChannel()).isEqualTo(3);
        fake.emit(FfiEvent.newBuilder()
                .setCaptureAudioFrame(CaptureAudioFrameCallback.newBuilder()
                        .setAsyncId(captureAudio.getRequestAsyncId())
                        .buildPartial())
                .buildPartial());
        audioFuture.get(2, TimeUnit.SECONDS);

        VideoFrame frame1 = videoFrame(1);
        VideoFrame frame2 = videoFrame(2);
        VideoFrame frame3 = videoFrame(3);
        sync.captureVideo(frame1, 1_000L, VideoRotation.ROTATION_90);
        sync.captureVideo(frame2, 2_000L);
        sync.captureVideo(frame3, 3_000L, VideoRotation.ROTATION_270);

        awaitCondition("three video frames captured",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 3);
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);

        List<FfiRequest> captures = fake.requests.stream()
                .filter(request -> request.getMessageCase()
                        == FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                .toList();
        assertThat(captures).hasSize(3);
        assertThat(captures.get(0).getCaptureVideoFrame().getTimestampUs()).isEqualTo(1_000L);
        assertThat(captures.get(1).getCaptureVideoFrame().getTimestampUs()).isEqualTo(2_000L);
        assertThat(captures.get(2).getCaptureVideoFrame().getTimestampUs()).isEqualTo(3_000L);
        assertThat(captures.get(0).getCaptureVideoFrame().getRotation())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                        .VIDEO_ROTATION_90);
        assertThat(captures.get(1).getCaptureVideoFrame().getRotation())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                        .VIDEO_ROTATION_0);
        assertThat(captures.get(2).getCaptureVideoFrame().getRotation())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                        .VIDEO_ROTATION_270);
        assertThat(captures).allSatisfy(request -> {
            assertThat(request.getCaptureVideoFrame().getSourceHandle())
                    .isEqualTo(VIDEO_HANDLE);
            assertThat(request.getCaptureVideoFrame().getBuffer().getWidth()).isEqualTo(4);
            assertThat(request.getCaptureVideoFrame().getBuffer().getHeight()).isEqualTo(3);
        });

        assertThat(pacer.awaitedDeadlines).hasSize(2);
        long interval = pacer.awaitedDeadlines.get(0) - pacer.initialNanos;
        assertThat(pacer.awaitedDeadlines.get(1) - pacer.awaitedDeadlines.get(0))
                .isEqualTo(interval);
        assertThat(interval).isEqualTo(100_000_000L);
        assertThat(sync.actualFps()).isCloseTo(10.0, org.assertj.core.data.Offset.offset(1e-6));
        sync.reset();
        assertThat(sync.actualFps()).isZero();
    }

    @Test
    void clearQueueDropsQueuedAndInFlightVideoViaGeneration() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        pacer.blockNextAwait();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        sync.captureVideo(videoFrame(1), 100L);
        sync.captureVideo(videoFrame(2), 200L);
        assertThat(pacer.awaitEntered.await(5, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Void> playout = sync.waitForPlayout();
        assertThat(playout.isDone()).isFalse();

        // clearQueue must wake the blocked pacing wait immediately without
        // needing releaseBlockedAwait() or worker thread interruption.
        sync.clearQueue();
        assertThat(pacer.awaitExited.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(pacer.lastAwaitCancelled).isTrue();
        assertThat(playout.get(2, TimeUnit.SECONDS)).isNull();
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)).isEqualTo(1);
        assertThat(fake.lastRequest(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                .getCaptureVideoFrame().getTimestampUs()).isEqualTo(100L);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CLEAR_AUDIO_BUFFER)).isEqualTo(1);

        sync.captureVideo(videoFrame(3), 300L);
        awaitCondition("new frame captured after clear",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 2);
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);
        assertThat(fake.lastRequest(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                .getCaptureVideoFrame().getTimestampUs()).isEqualTo(300L);
    }

    @Test
    void clearQueueWakesSystemPacerImmediatelyAndKeepsWorkerAlive() throws Exception {
        // 0.1 FPS => 10-second capture deadline under the real SYSTEM_PACER.
        sync = new AVSynchronizer(audioSource, videoSource, 0.1);

        sync.captureVideo(videoFrame(1), 100L);
        awaitCondition("first frame captured",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 1);
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);

        // With capacity 1, enqueuing frame 3 guarantees frame 2 was dequeued into
        // the 10-second SYSTEM_PACER deadline wait.
        sync.captureVideo(videoFrame(2), 200L);
        sync.captureVideo(videoFrame(3), 300L);
        CompletableFuture<Void> playout = sync.waitForPlayout();
        assertThat(playout.isDone()).isFalse();

        long startNanos = System.nanoTime();
        sync.clearQueue();
        assertThat(playout.get(2, TimeUnit.SECONDS)).isNull();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertThat(elapsedMs).isLessThan(5_000L);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)).isEqualTo(1);

        // Reset pacing and confirm the worker thread survived clearQueue() without
        // being killed by Thread.interrupt().
        sync.reset();
        sync.captureVideo(videoFrame(4), 400L);
        awaitCondition("post-clear frame captured by surviving worker",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 2);
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);
        assertThat(fake.lastRequest(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                .getCaptureVideoFrame().getTimestampUs()).isEqualTo(400L);
    }

    @Test
    void clearQueueDiscardsBlockedProducerAndOrdersBeforeAudioClear() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        pacer.blockNextAwait();
        // 10 FPS * 100 ms => bounded capacity 1.
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        sync.captureVideo(videoFrame(1), 100L);
        sync.captureVideo(videoFrame(2), 200L);
        assertThat(pacer.awaitEntered.await(5, TimeUnit.SECONDS)).isTrue();
        // Fill the single queue slot with frame 3 so frame 4 blocks on notFull.
        sync.captureVideo(videoFrame(3), 300L);

        CountDownLatch producerStarted = new CountDownLatch(1);
        CountDownLatch producerFinished = new CountDownLatch(1);
        AtomicReference<Throwable> producerError = new AtomicReference<>();
        Thread producer = new Thread(() -> {
            producerStarted.countDown();
            try {
                sync.captureVideo(videoFrame(4), 400L);
            } catch (Throwable t) {
                producerError.set(t);
            } finally {
                producerFinished.countDown();
            }
        }, "test-blocked-video-producer");
        producer.setDaemon(true);
        producer.start();
        try {
            assertThat(producerStarted.await(5, TimeUnit.SECONDS)).isTrue();
            awaitCondition("producer blocked on full queue",
                    () -> producer.getState() == Thread.State.WAITING);

            CompletableFuture<Void> playout = sync.waitForPlayout();
            assertThat(playout.isDone()).isFalse();

            AtomicLong capturesAtAudioClear = new AtomicLong(-1L);
            fake.requestHook = request -> {
                if (request.getMessageCase() == FfiRequest.MessageCase.CLEAR_AUDIO_BUFFER) {
                    capturesAtAudioClear.set(
                            fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME));
                }
            };

            sync.clearQueue();
            assertThat(pacer.awaitExited.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(producerFinished.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(producerError.get()).isNull();
            assertThat(playout.get(2, TimeUnit.SECONDS)).isNull();
            assertThat(capturesAtAudioClear.get()).isEqualTo(1L);
            assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)).isEqualTo(1);

            sync.captureVideo(videoFrame(5), 500L);
            awaitCondition("post-clear frame captured",
                    () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 2);
            sync.waitForPlayout().get(2, TimeUnit.SECONDS);
            assertThat(fake.lastRequest(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                    .getCaptureVideoFrame().getTimestampUs()).isEqualTo(500L);
        } finally {
            fake.requestHook = null;
            producer.interrupt();
            producer.join(2_000L);
        }
    }

    @Test
    void resetWakesPacedWaitDiscardsStaleFrameAndRestartsSchedule() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        pacer.blockNextAwait();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        sync.captureVideo(videoFrame(1), 100L);
        sync.captureVideo(videoFrame(2), 200L);
        assertThat(pacer.awaitEntered.await(5, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Void> playout = sync.waitForPlayout();
        assertThat(playout.isDone()).isFalse();

        // reset() must wake the blocked pacing wait immediately, discard frame 2,
        // and leave a clean pacing schedule without needing releaseBlockedAwait().
        sync.reset();
        assertThat(pacer.awaitExited.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(pacer.lastAwaitCancelled).isTrue();
        assertThat(playout.get(2, TimeUnit.SECONDS)).isNull();
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)).isEqualTo(1);
        assertThat(sync.actualFps()).isZero();

        // Subsequent frames start a fresh schedule at the current virtual clock.
        pacer.now.set(pacer.initialNanos + 50_000_000L);
        int deadlinesBeforePostReset = pacer.awaitedDeadlines.size();
        sync.captureVideo(videoFrame(3), 300L);
        awaitCondition("first post-reset frame captured immediately",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 2);
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);
        assertThat(pacer.awaitedDeadlines).hasSize(deadlinesBeforePostReset);
        assertThat(sync.actualFps()).isZero();

        sync.captureVideo(videoFrame(4), 400L);
        awaitCondition("second post-reset frame paced cleanly",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 3);
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);
        assertThat(pacer.awaitedDeadlines).hasSize(deadlinesBeforePostReset + 1);
        assertThat(pacer.awaitedDeadlines.get(deadlinesBeforePostReset))
                .isEqualTo(pacer.initialNanos + 150_000_000L);
        assertThat(sync.actualFps()).isCloseTo(10.0, Offset.offset(1e-6));
    }

    @Test
    void resetDuringInFlightCaptureFrameDoesNotPollutePacingOrFps() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        sync.captureVideo(videoFrame(1), 100L);
        awaitCondition("frame 1 captured",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 1);
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);

        CountDownLatch captureEntered = new CountDownLatch(1);
        CountDownLatch captureRelease = new CountDownLatch(1);
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME
                    && request.getCaptureVideoFrame().getTimestampUs() == 200L) {
                captureEntered.countDown();
                try {
                    captureRelease.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        try {
            sync.captureVideo(videoFrame(2), 200L);
            assertThat(captureEntered.await(5, TimeUnit.SECONDS)).isTrue();

            // Reset while frame 2 is executing off-lock inside videoSource.captureFrame().
            CompletableFuture<Void> playoutBeforeReset = sync.waitForPlayout();
            sync.reset();
            CompletableFuture<Void> playoutAfterReset = sync.waitForPlayout();
            // Both playout waiters must remain pending while captureFrame() is still running.
            assertThat(playoutBeforeReset.isDone()).isFalse();
            assertThat(playoutAfterReset.isDone()).isFalse();

            captureRelease.countDown();
            assertThat(playoutBeforeReset.get(2, TimeUnit.SECONDS)).isNull();
            assertThat(playoutAfterReset.get(2, TimeUnit.SECONDS)).isNull();
            assertThat(sync.actualFps()).isZero();

            // Advance virtual clock to 1.15s (< stale 1.2s deadline if afterProcess leaked).
            pacer.now.set(pacer.initialNanos + 150_000_000L);
            sync.captureVideo(videoFrame(3), 300L);
            awaitCondition("frame 3 captured after frame 2 unwound",
                    () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 3);
            sync.waitForPlayout().get(2, TimeUnit.SECONDS);

            // If frame 2's afterProcess() had run, nextFrameTimeNanos would have
            // been 1.2s (causing frame 3 to await 1.2s) and sendTimestamps would
            // hold 2 samples (producing non-zero actualFps).
            assertThat(pacer.awaitedDeadlines)
                    .containsExactly(pacer.initialNanos + 100_000_000L);
            assertThat(sync.actualFps()).isZero();

            sync.captureVideo(videoFrame(4), 400L);
            awaitCondition("frame 4 captured at fresh interval",
                    () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 4);
            sync.waitForPlayout().get(2, TimeUnit.SECONDS);
            assertThat(pacer.awaitedDeadlines).containsExactly(
                    pacer.initialNanos + 100_000_000L,
                    pacer.initialNanos + 250_000_000L);
            assertThat(sync.actualFps()).isCloseTo(10.0, Offset.offset(1e-6));
        } finally {
            captureRelease.countDown();
            fake.requestHook = null;
        }
    }

    @Test
    void clearQueueDuringInFlightCaptureFrameDoesNotPollutePacingOrFps() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        CountDownLatch captureEntered = new CountDownLatch(1);
        CountDownLatch captureRelease = new CountDownLatch(1);
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME
                    && request.getCaptureVideoFrame().getTimestampUs() == 100L) {
                captureEntered.countDown();
                try {
                    captureRelease.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        try {
            sync.captureVideo(videoFrame(1), 100L);
            assertThat(captureEntered.await(5, TimeUnit.SECONDS)).isTrue();

            // Clear while frame 1 is executing off-lock inside videoSource.captureFrame().
            CompletableFuture<Void> playoutBeforeClear = sync.waitForPlayout();
            sync.clearQueue();
            CompletableFuture<Void> playoutAfterClear = sync.waitForPlayout();
            // Both playout waiters must remain pending until captureFrame() returns.
            assertThat(playoutBeforeClear.isDone()).isFalse();
            assertThat(playoutAfterClear.isDone()).isFalse();

            captureRelease.countDown();
            assertThat(playoutBeforeClear.get(2, TimeUnit.SECONDS)).isNull();
            assertThat(playoutAfterClear.get(2, TimeUnit.SECONDS)).isNull();
            assertThat(sync.actualFps()).isZero();

            sync.captureVideo(videoFrame(2), 200L);
            awaitCondition("frame 2 captured after frame 1 unwound",
                    () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 2);
            sync.waitForPlayout().get(2, TimeUnit.SECONDS);

            // If frame 1's afterProcess() had run despite the generation bump,
            // nextFrameTimeNanos would have advanced to 1.1s (forcing frame 2 to
            // await) and sendTimestamps would already have 2 samples.
            assertThat(pacer.awaitedDeadlines).isEmpty();
            assertThat(sync.actualFps()).isZero();

            sync.captureVideo(videoFrame(3), 300L);
            awaitCondition("frame 3 paced from frame 2",
                    () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 3);
            sync.waitForPlayout().get(2, TimeUnit.SECONDS);
            assertThat(pacer.awaitedDeadlines)
                    .containsExactly(pacer.initialNanos + 100_000_000L);
            assertThat(sync.actualFps()).isCloseTo(10.0, Offset.offset(1e-6));
        } finally {
            captureRelease.countDown();
            fake.requestHook = null;
        }
    }

    @Test
    void concurrentSecondCloseWaitsForInFlightCaptureFrameToFinish() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        CountDownLatch captureEntered = new CountDownLatch(1);
        CountDownLatch captureRelease = new CountDownLatch(1);
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) {
                captureEntered.countDown();
                try {
                    captureRelease.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    // Keep holding until release so close()'s interrupt does not exit early.
                    try {
                        captureRelease.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                    Thread.currentThread().interrupt();
                }
            }
        };

        CountDownLatch firstCloseDone = new CountDownLatch(1);
        CountDownLatch secondCloseDone = new CountDownLatch(1);
        Thread firstCloser = new Thread(() -> {
            sync.close();
            firstCloseDone.countDown();
        }, "test-first-close");
        Thread secondCloser = new Thread(() -> {
            sync.close();
            secondCloseDone.countDown();
        }, "test-second-close");
        firstCloser.setDaemon(true);
        secondCloser.setDaemon(true);
        try {
            sync.captureVideo(videoFrame(1), 100L);
            assertThat(captureEntered.await(5, TimeUnit.SECONDS)).isTrue();

            firstCloser.start();
            awaitCondition("first close waiting on worker join",
                    () -> firstCloser.getState() == Thread.State.TIMED_WAITING);

            secondCloser.start();
            awaitCondition("second close waiting on worker join",
                    () -> secondCloser.getState() == Thread.State.TIMED_WAITING);
            assertThat(firstCloseDone.getCount()).isEqualTo(1L);
            assertThat(secondCloseDone.getCount()).isEqualTo(1L);

            captureRelease.countDown();
            assertThat(firstCloseDone.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(secondCloseDone.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            captureRelease.countDown();
            fake.requestHook = null;
            firstCloser.join(2_000L);
            secondCloser.join(2_000L);
        }
    }

    @Test
    void closeIsIdempotentCompletesWaitersAndLeavesSourcesOpen() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        pacer.blockNextAwait();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        sync.captureVideo(videoFrame(1), 10L);
        sync.captureVideo(videoFrame(2), 20L);
        assertThat(pacer.awaitEntered.await(5, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Void> waiting = sync.waitForPlayout();

        sync.close();
        assertThat(waiting.get(2, TimeUnit.SECONDS)).isNull();
        assertThat(fake.liveHandles).contains(AUDIO_HANDLE, VIDEO_HANDLE);
        sync.close();
        assertThat(fake.liveHandles).contains(AUDIO_HANDLE, VIDEO_HANDLE);

        int videoRequests = fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME);
        sync.captureVideo(videoFrame(3), 30L);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME))
                .isEqualTo(videoRequests);

        int audioRequests = fake.requestCount(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME);
        CompletableFuture<Void> afterClose =
                sync.captureAudio(AudioFrame.fromPcm16(new short[] {1}, 48_000, 1));
        assertThat(afterClose.isDone()).isTrue();
        assertThat(afterClose.isCompletedExceptionally()).isFalse();
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME))
                .isEqualTo(audioRequests);
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void reentrantDrainContinuationRunsOffLockAndCanCallBackIntoSynchronizer() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);
        pacer.blockNextAwait();
        sync.captureVideo(videoFrame(1), 1_000L);
        sync.captureVideo(videoFrame(2), 2_000L);
        assertThat(pacer.awaitEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Void> drained = sync.waitForPlayout();
        assertThat(drained.isDone()).isFalse();
        CountDownLatch continuationDone = new CountDownLatch(1);
        AtomicReference<Throwable> continuationError = new AtomicReference<>();
        AtomicReference<String> continuationThread = new AtomicReference<>();
        drained.thenRun(() -> {
            continuationThread.set(Thread.currentThread().getName());
            try {
                // Re-enter the synchronizer from the inline continuation: enqueue
                // another frame and block waiting for its drain completion. If
                // completion ran while holding the lock on the pacing worker this
                // would deadlock.
                sync.captureVideo(videoFrame(3), 3_000L);
                sync.waitForPlayout().get(2, TimeUnit.SECONDS);
                assertThat(sync.actualFps()).isNotNaN();
                sync.reset();
            } catch (Throwable t) {
                continuationError.set(t);
            } finally {
                continuationDone.countDown();
            }
        });

        pacer.releaseBlockedAwait();
        assertThat(continuationDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(continuationError.get()).isNull();
        assertThat(continuationThread.get()).startsWith("livekit-av-sync-drain");
        awaitCondition("nested frame captured",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 3);
    }

    @Test
    void constructorValidatesPacingAndQueueParameters() {
        assertThatThrownBy(() -> new AVSynchronizer(audioSource, videoSource, 0.0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AVSynchronizer(audioSource, videoSource, -5.0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AVSynchronizer(audioSource, videoSource, Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AVSynchronizer(audioSource, videoSource, 30.0, -1.0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private FfiResponse defaultResponse(FfiRequest request) {
        return switch (request.getMessageCase()) {
            case NEW_AUDIO_SOURCE -> FfiResponse.newBuilder()
                    .setNewAudioSource(NewAudioSourceResponse.newBuilder()
                            .setSource(OwnedAudioSource.newBuilder()
                                    .setHandle(FfiOwnedHandle.newBuilder()
                                            .setId(AUDIO_HANDLE))
                                    .setInfo(io.github.kongweiguang.livekit.rtc.internal.proto
                                            .AudioSourceInfo.newBuilder()
                                            .setType(io.github.kongweiguang.livekit.rtc.internal
                                                    .proto.AudioSourceType.AUDIO_SOURCE_NATIVE)
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial())
                    .buildPartial();
            case NEW_VIDEO_SOURCE -> FfiResponse.newBuilder()
                    .setNewVideoSource(NewVideoSourceResponse.newBuilder()
                            .setSource(OwnedVideoSource.newBuilder()
                                    .setHandle(FfiOwnedHandle.newBuilder()
                                            .setId(VIDEO_HANDLE))
                                    .setInfo(VideoSourceInfo.newBuilder()
                                            .setType(VideoSourceType.VIDEO_SOURCE_NATIVE)
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial())
                    .buildPartial();
            case CAPTURE_AUDIO_FRAME -> FfiResponse.newBuilder()
                    .setCaptureAudioFrame(CaptureAudioFrameResponse.newBuilder()
                            .setAsyncId(request.getCaptureAudioFrame().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
    }

    private static VideoFrame videoFrame(int seed) {
        byte[] data = new byte[48];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (seed + i);
        }
        return new VideoFrame(4, 3, VideoBufferType.RGBA, data);
    }

    private static void awaitCondition(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
        }
    }

    /**
     * Deterministic pacer that advances its virtual clock to each requested
     * deadline. A test can arm a one-shot blocking wait to hold a frame at its
     * pacing slot; the wait exits immediately either when
     * {@link #releaseBlockedAwait()} is called or when the synchronizer cancels
     * the wait via {@code wakeup}.
     */
    private static final class ControllablePacer implements AVSynchronizer.Pacer {

        final long initialNanos = 1_000_000_000L;
        final AtomicLong now = new AtomicLong(initialNanos);
        final List<Long> awaitedDeadlines = new CopyOnWriteArrayList<>();
        final AtomicBoolean blockArmed = new AtomicBoolean();
        final AtomicBoolean released = new AtomicBoolean();
        volatile CountDownLatch awaitEntered = new CountDownLatch(1);
        volatile CountDownLatch awaitExited = new CountDownLatch(1);
        volatile boolean lastAwaitCancelled;
        private volatile ReentrantLock activeLock;
        private volatile Condition activeWakeup;

        void blockNextAwait() {
            awaitEntered = new CountDownLatch(1);
            awaitExited = new CountDownLatch(1);
            released.set(false);
            lastAwaitCancelled = false;
            blockArmed.set(true);
        }

        void releaseBlockedAwait() {
            released.set(true);
            ReentrantLock lock = activeLock;
            Condition wakeup = activeWakeup;
            if (lock != null && wakeup != null) {
                lock.lock();
                try {
                    wakeup.signalAll();
                } finally {
                    lock.unlock();
                }
            }
        }

        @Override
        public long nanoTime() {
            return now.get();
        }

        @Override
        public void awaitUntilLocked(
                long deadlineNanos,
                ReentrantLock lock,
                Condition wakeup,
                BooleanSupplier cancelled)
                throws InterruptedException {
            activeLock = lock;
            activeWakeup = wakeup;
            awaitedDeadlines.add(deadlineNanos);
            if (blockArmed.compareAndSet(true, false)) {
                awaitEntered.countDown();
                try {
                    while (!cancelled.getAsBoolean() && !released.get()) {
                        wakeup.await();
                    }
                } finally {
                    lastAwaitCancelled = cancelled.getAsBoolean();
                    awaitExited.countDown();
                }
            }
            if (cancelled.getAsBoolean()) {
                lastAwaitCancelled = true;
                return;
            }
            now.accumulateAndGet(deadlineNanos, Math::max);
        }
    }
}
