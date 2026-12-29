/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

/**
 * Proactive FlexFEC overhead preset used with {@link FecProtectionMode#FIXED}
 * and {@link FecProtectionMode#MINIMUM}.
 *
 * <p>Mirrors {@code livekit.proto.FecProtectionLevel}.
 */
public enum FecProtectionLevel {
    /** Native SDK default preset (currently {@link #LOW}). */
    UNSPECIFIED,
    /** Approximately 15% repair packet overhead. */
    LOW,
    /** Approximately 25% repair packet overhead. */
    MEDIUM,
    /** Approximately 35% repair packet overhead. */
    HIGH
}
