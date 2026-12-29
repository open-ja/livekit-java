/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import java.util.Objects;

/**
 * Immutable FlexFEC protection policy for a published or subscribed video track.
 *
 * <p>{@code level} is used by {@link FecProtectionMode#FIXED} and
 * {@link FecProtectionMode#MINIMUM}. For {@link FecProtectionMode#DISABLED} and
 * {@link FecProtectionMode#ADAPTIVE} (or when {@code level} is {@code null}),
 * {@code level} is normalized to {@link FecProtectionLevel#UNSPECIFIED} so
 * semantically identical policies are always equal.
 *
 * @param mode protection mode (required)
 * @param level protection level preset (normalized to {@link FecProtectionLevel#UNSPECIFIED}
 *     when {@code null} or when ignored by {@code mode})
 */
public record FecProtection(FecProtectionMode mode, FecProtectionLevel level) {

    private static final FecProtection DISABLED =
            new FecProtection(FecProtectionMode.DISABLED, FecProtectionLevel.UNSPECIFIED);
    private static final FecProtection ADAPTIVE =
            new FecProtection(FecProtectionMode.ADAPTIVE, FecProtectionLevel.UNSPECIFIED);
    private static final FecProtection FIXED_DEFAULT =
            new FecProtection(FecProtectionMode.FIXED, FecProtectionLevel.UNSPECIFIED);
    private static final FecProtection MINIMUM_DEFAULT =
            new FecProtection(FecProtectionMode.MINIMUM, FecProtectionLevel.UNSPECIFIED);

    public FecProtection {
        Objects.requireNonNull(mode, "mode");
        if (level == null
                || mode == FecProtectionMode.DISABLED
                || mode == FecProtectionMode.ADAPTIVE) {
            level = FecProtectionLevel.UNSPECIFIED;
        }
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
        return FIXED_DEFAULT;
    }

    /** Enables fixed FlexFEC protection at the specified {@code level}. */
    public static FecProtection fixed(FecProtectionLevel level) {
        Objects.requireNonNull(level, "level");
        return level == FecProtectionLevel.UNSPECIFIED
                ? FIXED_DEFAULT
                : new FecProtection(FecProtectionMode.FIXED, level);
    }

    /** Enables adaptive FlexFEC protection with a minimum floor at the native default level. */
    public static FecProtection minimum() {
        return MINIMUM_DEFAULT;
    }

    /** Enables adaptive FlexFEC protection with a minimum floor at the specified {@code level}. */
    public static FecProtection minimum(FecProtectionLevel level) {
        Objects.requireNonNull(level, "level");
        return level == FecProtectionLevel.UNSPECIFIED
                ? MINIMUM_DEFAULT
                : new FecProtection(FecProtectionMode.MINIMUM, level);
    }
}
