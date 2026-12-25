package ai.protomolt.proto.schema.apicurio;

import com.microsoft.kiota.ApiException;
import io.apicurio.registry.rest.client.models.ProblemDetails;
import io.apicurio.registry.rest.client.models.RuleViolationProblemDetails;

/** What a failure of the Apicurio SDK says. */
final class ApicurioErrors {

    private ApicurioErrors() {
    }

    /** The SDK failure in the cause chain of {@code error}, or null without one. */
    static ApiException find(Throwable error) {
        return find(ApiException.class, error);
    }

    /** Whether {@code error} comes from an answer that does not say what was asked for. */
    static boolean isUnreadableAnswer(Throwable error) {
        return find(ApicurioAnswerException.class, error) != null;
    }

    private static <T extends Throwable> T find(Class<T> type, Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (type.isInstance(current)) {
                return type.cast(current);
            }
        }
        return null;
    }

    /**
     * The HTTP status of the answer. The status in its problem document counts only when the
     * failure has no HTTP status: an error 500 whose body says 404 is not a "not found".
     */
    static int statusOf(ApiException error) {
        if (error.getResponseStatusCode() != 0) {
            return error.getResponseStatusCode();
        }
        Integer status = null;
        if (error instanceof RuleViolationProblemDetails problem) {
            status = problem.getStatus();
        } else if (error instanceof ProblemDetails problem) {
            status = problem.getStatus();
        }
        return status == null ? 0 : status;
    }

    /** Whether the registry answered that it does not hold what was asked for. */
    static boolean isNotFound(Throwable error) {
        ApiException api = find(error);
        return api != null && statusOf(api) == 404;
    }
}
