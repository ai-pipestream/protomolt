package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class UndeliveredCommandTest {

    /** The first one is always the offer of task one with a blank objective. */
    @ParameterizedTest(name = "{0} of {1}, {2}: {4}")
    @CsvSource(delimiter = '|', textBlock = """
            # tool             | task | code                    | reason             | repeats
            delegation-offer   | one  | invalid-input           | blank objective    | true
            delegation-offer   | one  | invalid-input           | check named twice  | true
            delegation-cancel  | one  | delegation-not-recorded | unknown task       | true
            delegation-offer   | two  | invalid-input           | blank objective    | true
            delegation-offer   | ''   | invalid-input           | blank objective    | true
            delegation-offer   | two  | invalid-input           | check named twice  | false
            delegation-offer   | two  | request-too-large       | blank objective    | false
            delegation-message | two  | invalid-input           | blank objective    | false
            """)
    void aMistakeIsRepeatedOnTheSameTaskOrInTheSameWay(String tool, String task, String code, String reason,
                                                       boolean repeats) {
        UndeliveredCommand first = command("delegation-offer", "one", "invalid-input", "blank objective");
        assertThat(command(tool, task, code, reason).repeats(first)).isEqualTo(repeats);
    }

    @ParameterizedTest
    @CsvSource({"one,delegation-offer for task one (invalid-input): blank objective",
            "'',delegation-offer (invalid-input): blank objective"})
    void aReportNamesTheTaskWhenThereIsOne(String task, String report) {
        assertThat(command("delegation-offer", task, "invalid-input", "blank objective").report())
                .isEqualTo(report);
    }

    private static UndeliveredCommand command(String tool, String task, String code, String reason) {
        return new UndeliveredCommand(tool, new ObjectMapper().createObjectNode().put("taskId", task), code,
                reason, "/kept");
    }
}
