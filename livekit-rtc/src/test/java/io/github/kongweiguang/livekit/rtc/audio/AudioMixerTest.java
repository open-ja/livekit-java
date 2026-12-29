/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomTestSupport;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamType;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioStreamResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioFrameBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioStream;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.StreamState;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class AudioMixerTest {

    @Test
    void mixesMultipleStreamsAndClampsPositiveAndNegativeSaturation() {
        AudioMixer mixer = new AudioMixer(48_000, 1, 4, 20, 100);
        try {
            List<AudioFrame> frames = new ArrayList<>();
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {30_000, -30_000, 1_000, 2_000}, 48_000, 1)));
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {30_000, -30_000, 500, 500}, 48_000, 1)));
            mixer.endInput();
            for (AudioFrame frame : mixer) {
                frames.add(frame);
            }
            assertThat(frames).hasSize(1);
            assertThat(frames.get(0).samplesPerChannel()).isEqualTo(4);
            assertThat(frames.get(0).pcm16())
                    .containsExactly((short) 32_767, (short) -32_768, (short) 1_500, (short) 2_500);
        } finally {
            mixer.close();
        }
    }

    @Test
    void shorterAndStereoStreamsAreZeroPaddedIntoFixedBlocks() {
        AudioMixer mixer = new AudioMixer(48_000, 2, 3, 20, 100);
        try {
            // 2 stereo sample-frames per channel = 4 interleaved shorts
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {1, 2, 3, 4}, 48_000, 2)));
            // 3 stereo sample-frames = 6 shorts (exact block)
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {10, 20, 30, 40, 50, 60}, 48_000, 2)));
            mixer.endInput();
            List<AudioFrame> output = new ArrayList<>();
            for (AudioFrame frame : mixer) {
                output.add(frame);
            }
            assertThat(output).hasSize(1);
            assertThat(output.get(0).numChannels()).isEqualTo(2);
            assertThat(output.get(0).samplesPerChannel()).isEqualTo(3);
            assertThat(output.get(0).pcm16())
                    .containsExactly((short) 11, (short) 22, (short) 33,
                            (short) 44, (short) 50, (short) 60);
        } finally {
            mixer.close();
        }
    }

    @Test
    void preservesRemainingSamplesAcrossRoundsAndRemovesExhaustedStream() {
        AudioMixer mixer = new AudioMixer(48_000, 1, 2, 20, 100);
        try {
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {1, 2, 3, 4, 5, 6}, 48_000, 1)));
            mixer.addStream(List.of(AudioFrame.fromPcm16(new short[] {10, 20}, 48_000, 1)));
            mixer.endInput();
            List<short[]> blocks = new ArrayList<>();
            for (AudioFrame frame : mixer) {
                blocks.add(frame.pcm16());
            }
            assertThat(blocks).hasSize(3);
            assertThat(blocks.get(0)).containsExactly((short) 11, (short) 22);
            assertThat(blocks.get(1)).containsExactly((short) 3, (short) 4);
            assertThat(blocks.get(2)).containsExactly((short) 5, (short) 6);
        } finally {
            mixer.close();
        }
    }

    @Test
    void dynamicAddRemoveAndEndInputSemantics() {
        AudioMixer mixer = new AudioMixer(48_000, 1, 2, 20, 100);
        try {
            AudioFrame a = AudioFrame.fromPcm16(new short[] {1, 2, 3, 4}, 48_000, 1);
            List<AudioFrame> aSource = List.of(a);
            mixer.addStream(aSource);
            Optional<AudioFrame> first = mixer.nextFrame();
            assertThat(first).isPresent();
            assertThat(first.get().pcm16()).containsExactly((short) 1, (short) 2);

            mixer.removeStream(aSource);
            mixer.removeStream(List.of()); // removing unknown source is a no-op
            mixer.addStream(List.of(AudioFrame.fromPcm16(new short[] {10, 20}, 48_000, 1)));
            mixer.endInput();
            assertThatThrownBy(() -> mixer.addStream(List.of(a)))
                    .isInstanceOf(IllegalStateException.class);

            Optional<AudioFrame> second = mixer.nextFrame();
            assertThat(second).isPresent();
            assertThat(second.get().pcm16()).containsExactly((short) 10, (short) 20);
            assertThat(mixer.nextFrame()).isEmpty();
        } finally {
            mixer.close();
        }
    }

    @Test
    void closeWakesBlockedPullAndIsIdempotent() throws Exception {
        AudioMixer mixer = new AudioMixer(48_000, 1);
        AtomicReference<Optional<AudioFrame>> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread consumer = new Thread(() -> {
            try {
                result.set(mixer.nextFrame());
            } catch (Throwable t) {
                error.set(t);
            }
        }, "mixer-consumer");
        consumer.start();
        awaitCondition("consumer blocks waiting for mixer input",
                () -> consumer.getState() == Thread.State.WAITING);
        mixer.close();
        consumer.join(5_000);
        assertThat(consumer.isAlive()).isFalse();
        assertThat(error.get()).isNull();
        assertThat(result.get()).isEmpty();
        mixer.close();
        assertThatThrownBy(() -> mixer.addStream(List.of()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void concurrentRemoveAndCloseDuringMixRoundNeverCorruptsPendingBuffers() throws Exception {
        AudioMixer mixer = new AudioMixer(48_000, 1, 8_192, 50, 100);
        List<Iterable<AudioFrame>> sources = new ArrayList<>();
        for (int s = 0; s < 12; s++) {
            int seed = s + 1;
            sources.add(() -> new java.util.Iterator<>() {
                private int produced;

                @Override
                public boolean hasNext() {
                    return produced < 20_000;
                }

                @Override
                public AudioFrame next() {
                    produced++;
                    short[] samples = new short[1_024];
                    for (int i = 0; i < samples.length; i++) {
                        samples[i] = (short) ((seed + produced + i) & 0x7fff);
                    }
                    return AudioFrame.fromPcm16(samples, 48_000, 1);
                }
            });
        }
        try {
            for (Iterable<AudioFrame> source : sources) {
                mixer.addStream(source);
            }
            AtomicReference<Throwable> failure = new AtomicReference<>();
            java.util.concurrent.atomic.AtomicBoolean stop =
                    new java.util.concurrent.atomic.AtomicBoolean();
            Thread consumer = new Thread(() -> {
                try {
                    while (!stop.get()) {
                        Optional<AudioFrame> frame = mixer.nextFrame();
                        if (frame.isEmpty()) {
                            return;
                        }
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }, "mixer-stress-consumer");
            Thread mutator = new Thread(() -> {
                try {
                    int index = 0;
                    while (!stop.get()) {
                        Iterable<AudioFrame> source = sources.get(index++ % sources.size());
                        mixer.removeStream(source);
                        mixer.addStream(source);
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }, "mixer-stress-mutator");
            consumer.start();
            mutator.start();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(700);
            while (System.nanoTime() < deadline && failure.get() == null) {
                Thread.sleep(10);
            }
            stop.set(true);
            mutator.join(5_000);
            mixer.close();
            consumer.join(5_000);
            assertThat(mutator.isAlive()).isFalse();
            assertThat(consumer.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
        } finally {
            mixer.close();
        }
    }

    @Test
    void emptyMixerAfterEndInputEndsImmediately() {
        AudioMixer mixer = new AudioMixer(48_000, 1);
        try {
            mixer.endInput();
            assertThat(mixer.nextFrame()).isEmpty();
        } finally {
            mixer.close();
        }
    }

    @Test
    void stalledOrSlowFirstStreamDoesNotStarveOrPrematurelyEvictSecondStreamAfterEndInput()
            throws Exception {
        try (FakeAudioStreamEnv env = new FakeAudioStreamEnv()) {
            long healthyStreamHandle = 7_102L;
            AudioStream healthyStream = env.openStream(6_102L, healthyStreamHandle);
            AudioMixer mixer = new AudioMixer(48_000, 1, 2, 80, 100);
            Semaphore emitTrigger = new Semaphore(0);
            AtomicBoolean roundActive = new AtomicBoolean();
            AtomicBoolean stopProducer = new AtomicBoolean();
            AtomicReference<Throwable> producerError = new AtomicReference<>();

            Thread healthyProducer = new Thread(() -> {
                try {
                    while (!stopProducer.get()) {
                        if (!emitTrigger.tryAcquire(50, TimeUnit.MILLISECONDS)) {
                            continue;
                        }
                        // Deliver after a short delay while Stream 2 should still have its
                        // own per-stream wait budget; skip if the round already returned early.
                        Thread.sleep(5);
                        if (roundActive.get()) {
                            env.emitFrame(healthyStreamHandle, new short[] {10, 20});
                        }
                    }
                } catch (Throwable t) {
                    producerError.compareAndSet(null, t);
                }
            }, "mixer-healthy-producer");

            try {
                // Stream 1 takes 85 ms (> 80 ms streamTimeoutMs) on every round so a shared
                // roundDeadline would leave 0 ns for Stream 2 and evict it after 10 rounds.
                int totalRounds = 12;
                Iterable<AudioFrame> slowFirst = () -> new Iterator<>() {
                    private int count;

                    @Override
                    public boolean hasNext() {
                        return count < totalRounds;
                    }

                    @Override
                    public AudioFrame next() {
                        count++;
                        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(85));
                        emitTrigger.release();
                        return AudioFrame.fromPcm16(new short[] {1, 1}, 48_000, 1);
                    }
                };

                mixer.addStream(slowFirst);
                mixer.addStream(healthyStream);
                mixer.endInput();
                healthyProducer.start();

                List<short[]> mixedBlocks = new ArrayList<>();
                for (int r = 0; r < totalRounds; r++) {
                    roundActive.set(true);
                    Optional<AudioFrame> frame = mixer.nextFrame();
                    roundActive.set(false);
                    assertThat(frame).as("round %d", r + 1).isPresent();
                    mixedBlocks.add(frame.get().pcm16());
                }

                // Stream 2 must still be active after >10 rounds and drain cleanly to EOS.
                env.emitFrame(healthyStreamHandle, new short[] {30, 40});
                env.emitEos(healthyStreamHandle);
                Optional<AudioFrame> tail = mixer.nextFrame();
                assertThat(tail).isPresent();
                assertThat(tail.get().pcm16()).containsExactly((short) 30, (short) 40);
                assertThat(mixer.nextFrame()).isEmpty();

                assertThat(mixedBlocks).hasSize(totalRounds);
                for (short[] block : mixedBlocks) {
                    assertThat(block).containsExactly((short) 11, (short) 21);
                }
                assertThat(producerError.get()).isNull();
            } finally {
                stopProducer.set(true);
                healthyProducer.join(5_000);
                mixer.close();
                healthyStream.close();
            }
        }
    }

    @Test
    void stalledAudioStreamIsEvictedAfterEndInputWhileHealthyStreamDrainsCleanly()
            throws Exception {
        try (FakeAudioStreamEnv env = new FakeAudioStreamEnv()) {
            long stalledHandle = 7_201L;
            long healthyHandle = 7_202L;
            AudioStream stalledStream = env.openStream(6_201L, stalledHandle);
            AudioStream healthyStream = env.openStream(6_202L, healthyHandle);
            AudioMixer mixer = new AudioMixer(48_000, 1, 2, 20, 100);
            AtomicReference<Throwable> producerError = new AtomicReference<>();

            int totalFrames = 14;
            Thread producer = new Thread(() -> {
                try {
                    for (int i = 1; i <= totalFrames; i++) {
                        Thread.sleep(25);
                        env.emitFrame(healthyHandle, new short[] {(short) i, (short) (i * 2)});
                    }
                    env.emitEos(healthyHandle);
                } catch (Throwable t) {
                    producerError.compareAndSet(null, t);
                }
            }, "mixer-stalled-vs-healthy-producer");

            try {
                mixer.addStream(stalledStream);
                mixer.addStream(healthyStream);
                mixer.endInput();
                producer.start();

                List<short[]> received = new ArrayList<>();
                for (AudioFrame frame : mixer) {
                    received.add(frame.pcm16());
                }

                producer.join(5_000);
                assertThat(producer.isAlive()).isFalse();
                assertThat(producerError.get()).isNull();
                assertThat(received).hasSize(totalFrames);
                for (int i = 0; i < totalFrames; i++) {
                    short expected = (short) (i + 1);
                    assertThat(received.get(i))
                            .containsExactly(expected, (short) (expected * 2));
                }
                assertThat(mixer.nextFrame()).isEmpty();
            } finally {
                mixer.close();
                stalledStream.close();
                healthyStream.close();
            }
        }
    }

    @Test
    void equalDistinctListInputsAreKeyedByIdentityAndRemovedIndependently() {
        AudioMixer mixer = new AudioMixer(48_000, 1, 2, 20, 100);
        try {
            AudioFrame shared = AudioFrame.fromPcm16(new short[] {10, 20, 30, 40}, 48_000, 1);
            List<AudioFrame> first = new ArrayList<>(List.of(shared));
            List<AudioFrame> second = new ArrayList<>(List.of(shared));
            assertThat(first).isEqualTo(second);

            mixer.addStream(first);
            mixer.addStream(second);
            // Re-adding the exact same list instance remains idempotent.
            mixer.addStream(first);

            Optional<AudioFrame> block1 = mixer.nextFrame();
            assertThat(block1).isPresent();
            assertThat(block1.get().pcm16()).containsExactly((short) 20, (short) 40);

            // Mutate first after registration so its value hashCode/equals changes,
            // then remove only first by identity.
            first.add(AudioFrame.fromPcm16(new short[] {100, 200}, 48_000, 1));
            mixer.removeStream(first);
            mixer.endInput();

            Optional<AudioFrame> block2 = mixer.nextFrame();
            assertThat(block2).isPresent();
            assertThat(block2.get().pcm16()).containsExactly((short) 30, (short) 40);
            assertThat(mixer.nextFrame()).isEmpty();
        } finally {
            mixer.close();
        }
    }

    @Test
    void interruptionDuringMixRoundPreservesInterruptStatusAndDoesNotDropStream()
            throws Exception {
        try (FakeAudioStreamEnv env = new FakeAudioStreamEnv()) {
            long streamHandle = 7_301L;
            AudioStream stream = env.openStream(6_301L, streamHandle);
            AudioMixer mixer = new AudioMixer(48_000, 1, 2, 5_000, 100);
            try {
                mixer.addStream(stream);

                AtomicReference<Throwable> thrown = new AtomicReference<>();
                AtomicBoolean interruptFlagPreserved = new AtomicBoolean();
                Thread consumer = new Thread(() -> {
                    try {
                        mixer.nextFrame();
                    } catch (Throwable t) {
                        interruptFlagPreserved.set(Thread.currentThread().isInterrupted());
                        thrown.set(t);
                    }
                }, "mixer-interrupt-consumer");
                consumer.start();

                awaitCondition("consumer blocks inside mixRound pollFrame",
                        () -> consumer.getState() == Thread.State.TIMED_WAITING);
                consumer.interrupt();
                consumer.join(5_000);

                assertThat(consumer.isAlive()).isFalse();
                assertThat(thrown.get())
                        .isInstanceOf(LiveKitException.class)
                        .hasCauseInstanceOf(InterruptedException.class);
                assertThat(interruptFlagPreserved.get()).isTrue();

                // Stream must NOT have been marked exhausted/dropped by the consumer interrupt.
                env.emitFrame(streamHandle, new short[] {7, 8});
                env.emitEos(streamHandle);
                mixer.endInput();

                Optional<AudioFrame> recovered = mixer.nextFrame();
                assertThat(recovered).isPresent();
                assertThat(recovered.get().pcm16()).containsExactly((short) 7, (short) 8);
                assertThat(mixer.nextFrame()).isEmpty();
            } finally {
                mixer.close();
                stream.close();
            }
        }
    }

    @Test
    void nonInterruptStreamFailureDropsOnlyFailingStream() {
        AudioMixer mixer = new AudioMixer(48_000, 1, 2, 20, 100);
        try {
            Iterable<AudioFrame> failing = () -> new Iterator<>() {
                @Override
                public boolean hasNext() {
                    throw new IllegalStateException("broken audio source");
                }

                @Override
                public AudioFrame next() {
                    throw new AssertionError("unreachable");
                }
            };
            mixer.addStream(failing);
            mixer.addStream(List.of(AudioFrame.fromPcm16(new short[] {5, 6}, 48_000, 1)));
            mixer.endInput();

            Optional<AudioFrame> frame = mixer.nextFrame();
            assertThat(frame).isPresent();
            assertThat(frame.get().pcm16()).containsExactly((short) 5, (short) 6);
            assertThat(mixer.nextFrame()).isEmpty();
        } finally {
            mixer.close();
        }
    }

    @Test
    void constructorRejectsBlockSizeExceedingPcm16SampleCapacity() {
        assertThatThrownBy(() -> new AudioMixer(48_000, 1, Integer.MAX_VALUE / 2 + 1, 20, 100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too large");
        assertThatThrownBy(() -> new AudioMixer(
                48_000, 2, (Integer.MAX_VALUE / 2) / 2 + 1, 20, 100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too large");
        assertThatThrownBy(() -> new AudioMixer(48_000, 100_000, 100_000, 20, 100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too large");
        assertThatThrownBy(() -> new AudioMixer(Integer.MAX_VALUE, 6, 0, 20, 100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too large");
    }

    @Test
    void zeroSampleFramesDoNotEmitPhantomSilenceOrPreventStallEviction() throws Exception {
        // Finite stream containing only 0-sample frames emits nothing.
        AudioMixer finiteMixer = new AudioMixer(48_000, 1, 2, 20, 100);
        try {
            finiteMixer.addStream(List.of(
                    AudioFrame.create(48_000, 1, 0),
                    AudioFrame.create(48_000, 1, 0)));
            finiteMixer.endInput();
            assertThat(finiteMixer.nextFrame()).isEmpty();
        } finally {
            finiteMixer.close();
        }

        // A 0-sample frame followed by real audio still delivers the real audio.
        AudioMixer mixedWithReal = new AudioMixer(48_000, 1, 2, 20, 100);
        try {
            mixedWithReal.addStream(List.of(
                    AudioFrame.create(48_000, 1, 0),
                    AudioFrame.fromPcm16(new short[] {7, 8}, 48_000, 1)));
            mixedWithReal.endInput();
            Optional<AudioFrame> real = mixedWithReal.nextFrame();
            assertThat(real).isPresent();
            assertThat(real.get().pcm16()).containsExactly((short) 7, (short) 8);
            assertThat(mixedWithReal.nextFrame()).isEmpty();
        } finally {
            mixedWithReal.close();
        }

        // Metadata mismatch is still validated even for 0-sample frames.
        AudioMixer mismatchMixer = new AudioMixer(48_000, 1, 2, 20, 100);
        try {
            mismatchMixer.addStream(List.of(AudioFrame.create(44_100, 1, 0)));
            mismatchMixer.endInput();
            assertThatThrownBy(mismatchMixer::nextFrame)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("sample rate");
        } finally {
            mismatchMixer.close();
        }

        // Repeated 0-sample frames on an open AudioStream must neither emit phantom silence
        // nor reset stall eviction after endInput().
        try (FakeAudioStreamEnv env = new FakeAudioStreamEnv()) {
            long emptyHandle = 7_401L;
            AudioStream emptyStream = env.openStream(6_401L, emptyHandle);
            AudioMixer stalledEmptyMixer = new AudioMixer(48_000, 1, 2, 20, 100);
            AtomicBoolean stopProducer = new AtomicBoolean();
            AtomicReference<Throwable> producerError = new AtomicReference<>();

            Thread emptyProducer = new Thread(() -> {
                try {
                    while (!stopProducer.get()) {
                        env.emitFrame(emptyHandle, new short[0]);
                        Thread.sleep(10);
                    }
                } catch (Throwable t) {
                    producerError.compareAndSet(null, t);
                }
            }, "mixer-empty-frame-producer");

            try {
                stalledEmptyMixer.addStream(emptyStream);
                stalledEmptyMixer.endInput();
                emptyProducer.start();

                assertThat(stalledEmptyMixer.nextFrame()).isEmpty();
                assertThat(producerError.get()).isNull();
            } finally {
                stopProducer.set(true);
                emptyProducer.join(5_000);
                stalledEmptyMixer.close();
                emptyStream.close();
            }
        }
    }

    private static final class FakeAudioStreamEnv implements AutoCloseable {

        private final AudioTestFakeTransport fake = new AudioTestFakeTransport();
        private final FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        private final Room room = RoomTestSupport.room(runtime);
        private final List<LocalAudioTrack> tracks = new ArrayList<>();
        private final AtomicLong nextFrameHandle = new AtomicLong(90_000L);
        private final AtomicLong nextMemoryAddress = new AtomicLong(0x300000L);

        AudioStream openStream(long trackHandle, long streamHandle) {
            fake.trackHandle(trackHandle);
            fake.trackHandle(streamHandle);
            LocalAudioTrack track = new LocalAudioTrack(
                    room,
                    new TrackSnapshot("track-sid-" + trackHandle, "track",
                            TrackKind.AUDIO, StreamState.ACTIVE, false),
                    trackHandle);
            tracks.add(track);
            fake.requestHandler = request -> request.getMessageCase()
                    == FfiRequest.MessageCase.NEW_AUDIO_STREAM
                            ? FfiResponse.newBuilder()
                                    .setNewAudioStream(NewAudioStreamResponse.newBuilder()
                                            .setStream(OwnedAudioStream.newBuilder()
                                                    .setHandle(FfiOwnedHandle.newBuilder()
                                                            .setId(streamHandle))
                                                    .setInfo(AudioStreamInfo.newBuilder()
                                                            .setType(AudioStreamType
                                                                    .AUDIO_STREAM_NATIVE)
                                                            .buildPartial())
                                                    .buildPartial())
                                            .buildPartial())
                                    .buildPartial()
                            : FfiResponse.getDefaultInstance();
            return AudioStream.fromTrack(track);
        }

        void emitFrame(long streamHandle, short[] samples) {
            long frameHandle = nextFrameHandle.incrementAndGet();
            long address = nextMemoryAddress.addAndGet(256L);
            byte[] pcm = AudioFrame.fromPcm16(samples, 48_000, 1).pcmBytes();
            fake.trackHandle(frameHandle);
            fake.preloadMemory(address, pcm);
            fake.emit(FfiEvent.newBuilder()
                    .setAudioStreamEvent(AudioStreamEvent.newBuilder()
                            .setStreamHandle(streamHandle)
                            .setFrameReceived(AudioFrameReceived.newBuilder()
                                    .setFrame(OwnedAudioFrameBuffer.newBuilder()
                                            .setHandle(FfiOwnedHandle.newBuilder()
                                                    .setId(frameHandle))
                                            .setInfo(AudioFrameBufferInfo.newBuilder()
                                                    .setDataPtr(address)
                                                    .setNumChannels(1)
                                                    .setSampleRate(48_000)
                                                    .setSamplesPerChannel(samples.length))
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial())
                    .buildPartial());
        }

        void emitEos(long streamHandle) {
            fake.emit(FfiEvent.newBuilder()
                    .setAudioStreamEvent(AudioStreamEvent.newBuilder()
                            .setStreamHandle(streamHandle)
                            .setEos(AudioStreamEOS.getDefaultInstance())
                            .buildPartial())
                    .buildPartial());
        }

        @Override
        public void close() {
            for (LocalAudioTrack track : tracks) {
                DomainInternals.closeTrackHandle(track);
            }
            room.close();
            runtime.shutdown();
        }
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
}
