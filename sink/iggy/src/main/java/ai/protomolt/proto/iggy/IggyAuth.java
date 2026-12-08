package ai.protomolt.proto.iggy;

import java.util.Objects;

/**
 * Authentication credentials for an Apache Iggy binary TCP session. Secret values are
 * redacted from {@link Object#toString()} so configuration diagnostics never leak passwords
 * or personal access tokens.
 */
public sealed interface IggyAuth permits IggyAuth.UsernamePassword, IggyAuth.PersonalAccessToken {

    /**
     * Builds username/password credentials, trimming the username while preserving the exact
     * password characters.
     *
     * @param username non-blank Iggy username
     * @param password non-empty Iggy password
     * @return the validated credentials
     */
    static UsernamePassword usernamePassword(String username, String password) {
        return new UsernamePassword(username, password);
    }

    /**
     * Builds personal-access-token credentials.
     *
     * @param token non-blank personal access token
     * @return the validated credentials
     */
    static PersonalAccessToken personalAccessToken(String token) {
        return new PersonalAccessToken(token);
    }

    /** Username and password login credentials. */
    record UsernamePassword(String username, String password) implements IggyAuth {
        public UsernamePassword {
            if (username == null || username.isBlank()) {
                throw new IllegalArgumentException("Iggy username must not be blank");
            }
            username = username.trim();
            if (password == null || password.isEmpty()) {
                throw new IllegalArgumentException("Iggy password must not be empty");
            }
        }

        @Override
        public String toString() {
            return "UsernamePassword[username=" + username + ", password=<redacted>]";
        }
    }

    /** Personal access token login credentials. */
    record PersonalAccessToken(String token) implements IggyAuth {
        public PersonalAccessToken {
            Objects.requireNonNull(token, "token");
            token = token.trim();
            if (token.isEmpty()) {
                throw new IllegalArgumentException("Iggy personal access token must not be blank");
            }
        }

        @Override
        public String toString() {
            return "PersonalAccessToken[token=<redacted>]";
        }
    }
}
