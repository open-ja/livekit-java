/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.track.FecProtection;
import io.github.kongweiguang.livekit.rtc.track.FecProtectionLevel;
import io.github.kongweiguang.livekit.rtc.track.FecProtectionMode;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import org.junit.jupiter.api.Test;

/** Regression guard for optional-field presence in publish option serialization. */
class DomainProtoMappingTest {

    @Test
    void defaultPublishOptionsKeepUnspecifiedOptionalStringsAndFecAbsent() {
        io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublishOptions proto =
                DomainProtoMapping.toProto(TrackPublishOptions.defaults());
        assertThat(proto.hasStream()).isFalse();
        assertThat(proto.hasScalabilityMode()).isFalse();
        assertThat(proto.getScalabilityMode()).isEmpty();
        assertThat(proto.hasFec()).isFalse();
        assertThat(proto.getVideoCodec())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP8);
    }

    @Test
    void explicitStreamScalabilityModeAndFecAreSerialized() {
        io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublishOptions proto =
                DomainProtoMapping.toProto(TrackPublishOptions.builder()
                        .videoCodec(VideoCodec.VP9)
                        .stream("stream-1")
                        .scalabilityMode("L3T3_KEY")
                        .fec(FecProtection.minimum(FecProtectionLevel.MEDIUM))
                        .build());
        assertThat(proto.hasStream()).isTrue();
        assertThat(proto.getStream()).isEqualTo("stream-1");
        assertThat(proto.hasScalabilityMode()).isTrue();
        assertThat(proto.getScalabilityMode()).isEqualTo("L3T3_KEY");
        assertThat(proto.hasFec()).isTrue();
        assertThat(proto.getFec().getMode())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.FecProtectionMode.FEC_MODE_MINIMUM);
        assertThat(proto.getFec().getLevel())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.FecProtectionLevel.FEC_LEVEL_MEDIUM);
        assertThat(proto.getVideoCodec())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP9);
    }

    @Test
    void fecProtectionFactoriesNormalizeAndMapAllModesAndLevels() {
        assertThat(FecProtection.disabled())
                .isEqualTo(new FecProtection(FecProtectionMode.DISABLED, FecProtectionLevel.UNSPECIFIED));
        assertThat(FecProtection.adaptive())
                .isEqualTo(new FecProtection(FecProtectionMode.ADAPTIVE, FecProtectionLevel.UNSPECIFIED));
        assertThat(FecProtection.fixed())
                .isEqualTo(new FecProtection(FecProtectionMode.FIXED, FecProtectionLevel.UNSPECIFIED));
        assertThat(FecProtection.fixed(FecProtectionLevel.HIGH))
                .isEqualTo(new FecProtection(FecProtectionMode.FIXED, FecProtectionLevel.HIGH));
        assertThat(FecProtection.minimum())
                .isEqualTo(new FecProtection(FecProtectionMode.MINIMUM, FecProtectionLevel.UNSPECIFIED));
        assertThat(new FecProtection(FecProtectionMode.ADAPTIVE, null).level())
                .isEqualTo(FecProtectionLevel.UNSPECIFIED);
        assertThatThrownBy(() -> new FecProtection(null, FecProtectionLevel.LOW))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> FecProtection.fixed(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> FecProtection.minimum(null))
                .isInstanceOf(NullPointerException.class);

        var fixedLow = DomainProtoMapping.toProto(FecProtection.fixed(FecProtectionLevel.LOW));
        assertThat(fixedLow.getMode())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.FecProtectionMode.FEC_MODE_FIXED);
        assertThat(fixedLow.getLevel())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.FecProtectionLevel.FEC_LEVEL_LOW);
    }
}
