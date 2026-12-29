/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.RoomOptions;
import io.github.kongweiguang.livekit.rtc.track.DegradationPreference;
import io.github.kongweiguang.livekit.rtc.track.FecProtection;
import io.github.kongweiguang.livekit.rtc.track.FecProtectionLevel;
import io.github.kongweiguang.livekit.rtc.track.FecProtectionMode;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import org.junit.jupiter.api.Test;

/** Regression guard for optional-field presence in publish and room option serialization. */
class DomainProtoMappingTest {

    @Test
    void defaultPublishOptionsKeepUnspecifiedOptionalFieldsAbsent() {
        io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublishOptions proto =
                DomainProtoMapping.toProto(TrackPublishOptions.defaults());
        assertThat(proto.hasStream()).isFalse();
        assertThat(proto.hasScalabilityMode()).isFalse();
        assertThat(proto.getScalabilityMode()).isEmpty();
        assertThat(proto.hasDegradationPreference()).isFalse();
        assertThat(proto.hasFec()).isFalse();
        assertThat(proto.getVideoCodec())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP8);
    }

    @Test
    void explicitStreamScalabilityModeDegradationPreferenceAndFecAreSerialized() {
        TrackPublishOptions options = TrackPublishOptions.builder()
                .videoCodec(VideoCodec.VP9)
                .stream("stream-1")
                .scalabilityMode("L3T3_KEY")
                .degradationPreference(DegradationPreference.MAINTAIN_FRAMERATE)
                .fec(FecProtection.minimum(FecProtectionLevel.MEDIUM))
                .build();
        TrackPublishOptions equalCopy = TrackPublishOptions.builder()
                .videoCodec(VideoCodec.VP9)
                .stream("stream-1")
                .scalabilityMode("L3T3_KEY")
                .degradationPreference(DegradationPreference.MAINTAIN_FRAMERATE)
                .fec(FecProtection.minimum(FecProtectionLevel.MEDIUM))
                .build();
        assertThat(options).isEqualTo(equalCopy);
        assertThat(options.hashCode()).isEqualTo(equalCopy.hashCode());
        assertThat(options.toString()).contains("MAINTAIN_FRAMERATE").contains("MEDIUM");

        io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublishOptions proto =
                DomainProtoMapping.toProto(options);
        assertThat(proto.hasStream()).isTrue();
        assertThat(proto.getStream()).isEqualTo("stream-1");
        assertThat(proto.hasScalabilityMode()).isTrue();
        assertThat(proto.getScalabilityMode()).isEqualTo("L3T3_KEY");
        assertThat(proto.hasDegradationPreference()).isTrue();
        assertThat(proto.getDegradationPreference())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.DegradationPreference
                        .DEGRADATION_PREFERENCE_MAINTAIN_FRAMERATE);
        assertThat(proto.hasFec()).isTrue();
        assertThat(proto.getFec().getMode())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.FecProtectionMode.FEC_MODE_MINIMUM);
        assertThat(proto.getFec().getLevel())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.FecProtectionLevel.FEC_LEVEL_MEDIUM);
        assertThat(proto.getVideoCodec())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP9);
    }

    @Test
    void roomOptionsDefaultsKeepFlexFecAbsentAndValueSemanticsIncludeFlexFec() {
        var defaultProto = RoomProtoMapping.toProto(RoomOptions.defaults());
        assertThat(defaultProto.hasFlexFec()).isFalse();

        RoomOptions disabled = RoomOptions.builder().flexFec(false).build();
        RoomOptions disabledCopy = RoomOptions.builder().flexFec(false).build();
        assertThat(disabled).isEqualTo(disabledCopy).isNotEqualTo(RoomOptions.defaults());
        assertThat(disabled.hashCode()).isEqualTo(disabledCopy.hashCode());
        assertThat(disabled.toString()).contains("flexFec=false");

        var disabledProto = RoomProtoMapping.toProto(disabled);
        assertThat(disabledProto.hasFlexFec()).isTrue();
        assertThat(disabledProto.getFlexFec()).isFalse();
    }

    @Test
    void fecProtectionFactoriesNormalizeIgnoredLevelsAndMapAllModes() {
        assertThat(FecProtection.disabled())
                .isEqualTo(new FecProtection(FecProtectionMode.DISABLED, FecProtectionLevel.UNSPECIFIED))
                .isEqualTo(new FecProtection(FecProtectionMode.DISABLED, FecProtectionLevel.HIGH));
        assertThat(FecProtection.adaptive())
                .isEqualTo(new FecProtection(FecProtectionMode.ADAPTIVE, FecProtectionLevel.UNSPECIFIED))
                .isEqualTo(new FecProtection(FecProtectionMode.ADAPTIVE, FecProtectionLevel.MEDIUM));
        assertThat(FecProtection.fixed())
                .isSameAs(FecProtection.fixed(FecProtectionLevel.UNSPECIFIED));
        assertThat(FecProtection.fixed(FecProtectionLevel.HIGH))
                .isEqualTo(new FecProtection(FecProtectionMode.FIXED, FecProtectionLevel.HIGH));
        assertThat(FecProtection.minimum())
                .isSameAs(FecProtection.minimum(FecProtectionLevel.UNSPECIFIED));
        assertThat(new FecProtection(FecProtectionMode.FIXED, null).level())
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
