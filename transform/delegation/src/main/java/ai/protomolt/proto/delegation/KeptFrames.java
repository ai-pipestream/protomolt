package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.OpenTask;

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

        /** The same frame with other numbers. Only for one that the coordinator has not recorded. */
        private Sent renumbered(DelegateRequest.Builder numbers) {
            Sent moved = new Sent(sender, numbers.build());
            moved.suspect = suspect;
            moved.left = left;
            return moved;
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
                frames.add(sent.renumbered(sent.frame.toBuilder().setSeq(sent.frame.getSeq() - 1)));
            } else if (sent != notSent) {
                frames.add(sent);
            }
        }
    }

    /**
     * Gives the frames about one open task that the coordinator has not recorded the numbers that it
     * expects, so that a frame that is gone leaves no gap. Of the attempts of the task, only the open
     * one may have frames here.
     *
     * @return the numbers of the frames that come after these
     */
    OpenTask renumber(OpenTask expected) {
        OpenTask.Builder next = expected.toBuilder();
        List<Sent> all = List.copyOf(frames);
        frames.clear();
        for (Sent sent : all) {
            DelegateRequest.Builder frame = sent.frame.toBuilder();
            if (frame.getTaskId().equals(expected.getTaskId())) {
                if (frame.hasTaskMessage()) {
                    if (frame.getSeq() >= expected.getNextMessageSeq()) {
                        frame.setSeq(next.getNextMessageSeq());
                        next.setNextMessageSeq(frame.getSeq() + 1);
                    }
                } else if (frame.getSeq() >= expected.getNextSeq()) {
                    frame.setSeq(next.getNextSeq());
                    next.setNextSeq(frame.getSeq() + 1);
                    if (frame.hasProgress()) {
                        frame.getProgressBuilder().setProgressSeq(next.getNextProgressSeq());
                        next.setNextProgressSeq(next.getNextProgressSeq() + 1);
                    } else if (frame.hasCheckpoint()) {
                        frame.getCheckpointBuilder().setCheckpointSeq(next.getNextCheckpointSeq());
                        next.setNextCheckpointSeq(next.getNextCheckpointSeq() + 1);
                    }
                }
            }
            frames.add(sent.renumbered(frame));
        }
        return next.build();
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

    /** The attempts that have frames here. */
    List<ActiveTask> attempts() {
        return frames.stream().map(sent -> sent.sender).filter(ActiveTask.class::isInstance)
                .map(ActiveTask.class::cast).distinct().toList();
    }

    /** The result or failure of an attempt, if it is still here. */
    Optional<Sent> lastResultOf(ActiveTask attempt) {
        return of(attempt).stream().filter(sent -> sent.frame.hasCompletion() || sent.frame.hasFailed())
                .reduce((earlier, last) -> last);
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
