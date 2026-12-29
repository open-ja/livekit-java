/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.FfiException;
import io.github.kongweiguang.livekit.rtc.internal.proto.EnableRemoteTrackPublicationRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackMuteRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalTrackPublicationFecProtectionRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetRemoteTrackPublicationFecProtectionRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetRemoteTrackPublicationQualityRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetSubscribedRequest;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.track.FecProtection;
import io.github.kongweiguang.livekit.rtc.track.LocalTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.VideoQuality;

/**
 * Internal sync track/publication request helpers.
 *
 * <p>All handle borrowing routes through {@link DomainInternals} so public
 * track/publication types expose no lifecycle plumbing.
 */
public final class TrackOperations {

    private TrackOperations() {
    }

    public static void muteLocalTrack(FfiRuntime runtime, LocalTrack track, boolean muted) {
        FfiResponse response = DomainInternals.withTrackHandle(track, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setLocalTrackMute(LocalTrackMuteRequest.newBuilder()
                                .setTrackHandle(handleId)
                                .setMute(muted)
                                .buildPartial())
                        .buildPartial()));
        boolean resulting = muted;
        if (response != null
                && response.getMessageCase() == FfiResponse.MessageCase.LOCAL_TRACK_MUTE) {
            resulting = response.getLocalTrackMute().getMuted();
        }
        DomainInternals.updateTrackMuted(track, resulting);
    }

    public static void setRemoteTrackSubscribed(
            FfiRuntime runtime, RemoteTrackPublication publication, boolean subscribed) {
        DomainInternals.withPublicationHandle(publication, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setSetSubscribed(SetSubscribedRequest.newBuilder()
                                .setSubscribe(subscribed)
                                .setPublicationHandle(handleId)
                                .buildPartial())
                        .buildPartial()));
    }

    public static void setRemoteTrackEnabled(
            FfiRuntime runtime, RemoteTrackPublication publication, boolean enabled) {
        DomainInternals.withPublicationHandle(publication, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setEnableRemoteTrackPublication(
                                EnableRemoteTrackPublicationRequest.newBuilder()
                                        .setTrackPublicationHandle(handleId)
                                        .setEnabled(enabled)
                                        .buildPartial())
                        .buildPartial()));
    }

    public static void setRemoteTrackQuality(
            FfiRuntime runtime, RemoteTrackPublication publication, VideoQuality quality) {
        DomainInternals.withPublicationHandle(publication, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setSetRemoteTrackPublicationQuality(
                                SetRemoteTrackPublicationQualityRequest.newBuilder()
                                        .setTrackPublicationHandle(handleId)
                                        .setQuality(DomainProtoMapping.toProto(quality))
                                        .buildPartial())
                        .buildPartial()));
    }

    /** Updates FlexFEC protection on a published local video track without renegotiation. */
    public static void setLocalTrackFecProtection(
            FfiRuntime runtime, LocalTrackPublication publication, FecProtection protection) {
        FfiResponse response = DomainInternals.withPublicationHandle(publication, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setSetLocalTrackPublicationFecProtection(
                                SetLocalTrackPublicationFecProtectionRequest.newBuilder()
                                        .setTrackPublicationHandle(handleId)
                                        .setProtection(DomainProtoMapping.toProto(protection))
                                        .buildPartial())
                        .buildPartial()));
        if (response == null || !response.hasSetLocalTrackPublicationFecProtection()) {
            throw new FfiException(
                    "SetLocalTrackPublicationFecProtectionResponse was missing from FFI response"
                            + " (sid=" + publication.sid() + ")");
        }
        if (response.getSetLocalTrackPublicationFecProtection().hasError()) {
            String error = response.getSetLocalTrackPublicationFecProtection().getError();
            if (!error.isBlank()) {
                throw new FfiException("Failed to set local track FEC protection (sid="
                        + publication.sid() + "): " + error);
            }
        }
    }

    /** Updates FlexFEC repair requests for a remote video track without renegotiation. */
    public static void setRemoteTrackFecProtection(
            FfiRuntime runtime, RemoteTrackPublication publication, FecProtection protection) {
        DomainInternals.withPublicationHandle(publication, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setSetRemoteTrackPublicationFecProtection(
                                SetRemoteTrackPublicationFecProtectionRequest.newBuilder()
                                        .setTrackPublicationHandle(handleId)
                                        .setProtection(DomainProtoMapping.toProto(protection))
                                        .buildPartial())
                        .buildPartial()));
    }
}
