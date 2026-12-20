package ai.protomolt.proto.repo.proto;

import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.PutEntryRequest;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ArchivePutSecurityContractTest {
    private final ProtoValidator validator = ProtoValidator.create();
    private static final EntryAddress ADDRESS = EntryAddress.newBuilder()
            .setAccountId("account").setArchive("docs").setEntryId("entry").build();

    @Test
    void putEntrySecurityIsOptionalAndRequiresAtLeastOnePermissionWhenSet() throws Exception {
        var absent = PutEntryRequest.newBuilder().setAddress(ADDRESS).build();
        check(absent, true);
        assertThat(PutEntryRequest.getDescriptor().findFieldByName("security").getNumber()).isEqualTo(13);

        var granted = absent.toBuilder()
                .setSecurity(DocumentSecurity.newBuilder()
                        .addPermissions(AccessRule.newBuilder()
                                .setIdentityType("user-principal-name")
                                .setIdentity("analyst@example.com")
                                .setAccess(Access.ACCESS_READ)))
                .build();
        check(granted, true);
        check(absent.toBuilder().setSecurity(DocumentSecurity.getDefaultInstance()).build(), false);
    }

    private void check(Message message, boolean valid) throws Exception {
        var result = validator.validate(message);
        assertThat(result.valid()).as("%s: %s", message, result).isEqualTo(valid);
        assertThat(validator.validate(DynamicMessage.parseFrom(
                message.getDescriptorForType(), message.toByteArray())).valid())
                .as("dynamic %s", message.getDescriptorForType().getName()).isEqualTo(valid);
    }
}
