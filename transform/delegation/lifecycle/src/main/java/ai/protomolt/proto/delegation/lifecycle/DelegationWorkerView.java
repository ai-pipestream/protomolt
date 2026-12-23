package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;

/** Worker-facing projections. The coordinator retains the original entries for replay and review. */
public final class DelegationWorkerView {
    private DelegationWorkerView() {
    }

    /** Workers bid against the selected and allowed profiles, without the poster's rules. */
    public static TaskOffer offer(TaskOffer offer) {
        return offer.hasRoutingPolicy() ? offer.toBuilder().clearRoutingPolicy().build() : offer;
    }

    /** Projects a committed frame for delivery on a worker's stream. */
    public static DelegateResponse frame(DelegateResponse frame) {
        if (!frame.getOffer().hasRoutingPolicy()) {
            return frame;
        }
        return frame.toBuilder().setOffer(offer(frame.getOffer())).build();
    }

    /** True when returning an exact entry would expose coordinator-only metadata. */
    public static boolean hasPrivateFields(TranscriptEntry entry) {
        return entry.hasRequestBinding() || entry.getCoordinatorFrame().getOffer().hasRoutingPolicy();
    }

    /** Excludes private routing rules and the coordinator's request ledger from event reads. */
    public static TranscriptEntry entry(TranscriptEntry entry) {
        if (!hasPrivateFields(entry)) {
            return entry;
        }
        var view = entry.toBuilder().clearRequestBinding();
        if (entry.hasCoordinatorFrame()) {
            view.setCoordinatorFrame(frame(entry.getCoordinatorFrame()));
        }
        return view.build();
    }
}
