package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.DelegateRequest;

import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * What the coordinator may not have recorded, in the order in which the last stream of a
 * {@link DelegationWorker} got it. Guarded by the lock of that worker.
 */
final class KeptFrames {

    /** One frame that the coordinator may not have recorded. */
    static final class Sent {
        /**
         * The attempt, or the id of the task for a message about it. The coordinator counts the frames
         * of each sender on their own.
         */
        final Object sender;
        final DelegateRequest frame;
        /** Whether this frame may have ended an earlier stream. */
        boolean suspect;
        /**
         * Whether a stream has taken this frame, so that the coordinator may have recorded it. A call
         * that throws counts as not taken. Something between that forwards the frame and throws after
         * that is not noticed: the next message gets its number again, and is refused.
         */
        volatile boolean left;

        Sent(Object sender, DelegateRequest frame) {
            this.sender = sender;
            this.frame = frame;
        }
    }

    private final Deque<Sent> frames = new ArrayDeque<>();

    void add(Sent sent) {
        frames.add(sent);
    }

    void remove(Sent sent) {
        frames.remove(sent);
    }

    /**
     * Removes a frame that no stream has taken, and moves the later ones of its sender up by one
     * number. The coordinator has not recorded those, because of the gap before them.
     */
    void removeWithItsNumber(Sent notSent) {
        List<Sent> all = List.copyOf(frames);
        frames.clear();
        for (Sent sent : all) {
            if (sent.sender.equals(notSent.sender) && sent.frame.getSeq() > notSent.frame.getSeq()) {
                Sent moved = new Sent(sent.sender, sent.frame.toBuilder().setSeq(sent.frame.getSeq() - 1).build());
                moved.suspect = sent.suspect;
                frames.add(moved);
            } else if (sent != notSent) {
                frames.add(sent);
            }
        }
    }

    void removeIf(Predicate<Sent> condition) {
        frames.removeIf(condition);
    }

    int size() {
        return frames.size();
    }

    Sent oldest() {
        return frames.getFirst();
    }

    /** The frames of one sender. */
    List<Sent> of(Object sender) {
        return frames.stream().filter(sent -> sent.sender.equals(sender)).toList();
    }

    Optional<Sent> withId(String frameId) {
        return frames.stream().filter(sent -> sent.frame.getFrameId().equals(frameId)).findFirst();
    }

    /** The coordinator has read a frame of the last stream, so it has recorded everything before it. */
    void removeBefore(Sent read) {
        while (frames.getFirst() != read) {
            frames.removeFirst();
        }
    }

    /**
     * Hands all frames over to be sent once more, those of one sender after those of another. The
     * senders that may have ended an earlier stream come last.
     */
    void sendAgain(Consumer<Sent> stream) {
        Map<Object, List<Sent>> bySender = frames.stream()
                .collect(Collectors.groupingBy(sent -> sent.sender, LinkedHashMap::new, Collectors.toList()));
        frames.clear();
        bySender.values().stream()
                .sorted(Comparator.comparing(sents -> sents.stream().anyMatch(sent -> sent.suspect)))
                .forEach(sents -> sents.forEach(stream));
    }
}
