package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class FeedFramesTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** The frames that every coordinator can read, and how many of them this one knows. */
    private final List<String> stored = List.of("frame-1", "frame-2", "frame-3");
    private int known = stored.size();
    private final List<Long> asked = new ArrayList<>();
    private final FeedFrames frames = new FeedFrames(this::watch);

    /** As {@code delegation-watch} does, which looks at the stored transcript for a reader past its end. */
    private ObjectNode watch(ObjectNode arguments) {
        long after = arguments.path("afterCursor").asLong();
        asked.add(after);
        if (after > known) {
            known = stored.size();
        }
        ObjectNode answer = MAPPER.createObjectNode();
        var events = answer.putArray("events");
        if (after < known) {
            events.addObject().put("cursor", after + 1).putObject("entry")
                    .putObject(after % 2 == 0 ? "workerFrame" : "coordinatorFrame")
                    .put("frameId", stored.get((int) after));
        }
        return answer;
    }

    @Test
    void aFrameThatIsThereCostsOneQuestion() {
        assertThat(frames.idAt(2)).isEqualTo("frame-2");
        assertThat(frames.idAt(3)).isEqualTo("frame-3");
        assertThat(asked).containsExactly(1L, 2L);
    }

    /** The question for the event itself does not show that the host has read it. */
    @Test
    void aCoordinatorThatIsBehindByOneEventCatchesUp() {
        known = 2;
        assertThat(frames.idAt(3)).isEqualTo("frame-3");
    }

    @Test
    void aCoordinatorWithoutTheEventHasNoFrame() {
        assertThat(frames.idAt(4)).isEmpty();
    }

    @Test
    void onlyAFrameThatTheHostDidNotKeepCanBeAnyOne() {
        assertThat(FeedFrames.isSame("frame-1", "frame-1")).isTrue();
        assertThat(FeedFrames.isSame("frame-1", "frame-2")).isFalse();
        assertThat(FeedFrames.isSame("frame-1", "")).isFalse();
        assertThat(FeedFrames.isSame("", "frame-2")).isTrue();
        assertThat(FeedFrames.isSame("", "")).isFalse();
    }

    @Test
    void aFrameThatIsKnownToBeLostIsNotMissed() {
        assertThat(FeedFrames.isSame(FeedFrames.LOST, "")).isTrue();
        assertThat(FeedFrames.isSame(FeedFrames.LOST, "frame-2")).isTrue();
    }
}
