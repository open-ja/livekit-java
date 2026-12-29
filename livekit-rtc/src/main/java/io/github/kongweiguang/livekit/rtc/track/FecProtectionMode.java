/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

/**
 * Proactive FlexFEC protection mode for a video track.
 *
 * <p>Mirrors {@code livekit.proto.FecProtectionMode}.
 */
public enum FecProtectionMode {
    /** No proactive FlexFEC protection. */
    DISABLED,
    /** Protection adapts dynamically to observed packet loss. */
    ADAPTIVE,
    /** Constant protection at the configured {@link FecProtectionLevel}. */
    FIXED,
    /** Adaptive protection that never drops below the configured {@link FecProtectionLevel}. */
    MINIMUM
}
