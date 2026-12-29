/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import java.util.Objects;

/**
 * Immutable FlexFEC protection policy for a published or subscribed video track.
 *
 * <p>{@code level} is used by {@link FecProtectionMode#FIXED} and
 * {@link FecProtectionMode#MINIMUM} and ignored by {@link FecProtectionMode#DISABLED}
 * and {@link FecProtectionMode#ADAPTIVE}. Passing {@code null} for {@code level}
 * normalizes to {@link FecProtectionLevel#UNSPECIFIED} so callers never observe
 * a null enum component.
 *
 * @param mode protection mode (required)
 * @param level protection level preset (defaults to {@link FecProtectionLevel#UNSPECIFIED})
 */
public record FecProtection(FecProtectionMode mode, FecProtectionLevel level) {

    private static final FecProtection DISABLED =
            new FecProtection(FecProtectionMode.DISABLED, FecProtectionLevel.UNSPECIFIED);
    private static final FecProtection ADAPTIVE =
            new FecProtection(FecProtectionMode.ADAPTIVE, FecProtectionLevel.UNSPECIFIED);

    public FecProtection {
        Objects.requireNonNull(mode, "mode");
        level = level == null ? FecProtectionLevel.UNSPECIFIED : level;
    }

    /** Disables proactive FlexFEC protection. */
    public static FecProtection disabled() {
        return DISABLED;
    }

    /** Enables adaptive FlexFEC protection driven by observed packet loss. */
    public static FecProtection adaptive() {
        return ADAPTIVE;
    }

    /** Enables fixed FlexFEC protection at the native SDK default level. */
    public static FecProtection fixed() {
        return new FecProtection(FecProtectionMode.FIXED, FecProtectionLevel.UNSPECIFIED);
    }

    /** Enables fixed FlexFEC protection at the specified {@code level}. */
    public static FecProtection fixed(FecProtectionLevel level) {
        return new FecProtection(FecProtectionMode.FIXED, Objects.requireNonNull(level, "level"));
    }

    /** Enables adaptive FlexFEC protection with a minimum floor at the native default level. */
    public static FecProtection minimum() {
        return new FecProtection(FecProtectionMode.MINIMUM, FecProtectionLevel.UNSPECIFIED);
    }

    /** Enables adaptive FlexFEC protection with a minimum floor at the specified {@code level}. */
    public static FecProtection minimum(FecProtectionLevel level) {
        return new FecProtection(
                FecProtectionMode.MINIMUM, Objects.requireNonNull(level, "level"));
    }
}
