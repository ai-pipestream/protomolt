package ai.protomolt.proto.pipeline;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.grpc.workflow.v1.TypedEdge;
import ai.protomolt.proto.repo.spi.CallerIdentityExpansion;
import ai.protomolt.proto.repo.spi.DocumentSecurityTerms;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.IdentityLink;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.TextFormat;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static ai.protomolt.proto.pipeline.AclMappingTestSupport.caller;
import static ai.protomolt.proto.pipeline.AclMappingTestSupport.loadEdge;
import static ai.protomolt.proto.pipeline.AclMappingTestSupport.loadRegistry;
import static ai.protomolt.proto.pipeline.AclMappingTestSupport.mapIdentityLinks;
import static ai.protomolt.proto.pipeline.AclMappingTestSupport.mapSecurity;
import static ai.protomolt.proto.pipeline.AclMappingTestSupport.parseText;
import static ai.protomolt.proto.pipeline.AclMappingTestSupport.principal;
import static ai.protomolt.proto.pipeline.AclMappingTestSupport.reads;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for SharePoint role-assignment, site-group, and Entra group-delta mapping configs.
 */
class SharePointSecurityMappingTest {

    private static DescriptorRegistry registry;
    private static TypedEdge edge;
    private static TypedEdge links;
    private static TypedEdge groupLinks;
    private static Descriptor siteAcl;
    private static Descriptor siteGroupMembers;
    private static Descriptor groupChange;

    @BeforeAll
    static void load() throws Exception {
        registry = loadRegistry("acl/microsoft-v1.binpb");
        edge = loadEdge("acl/sharepoint-document-security.textproto");
        links = loadEdge("acl/sharepoint-identity-links.textproto");
        groupLinks = loadEdge("acl/entra-group-links.textproto");
        siteAcl = registry.findDescriptorByFullName("ai.pipestream.microsoft.v1.SiteAcl");
        siteGroupMembers = registry.findDescriptorByFullName("ai.pipestream.microsoft.v1.SiteGroupMembers");
        groupChange = registry.findDescriptorByFullName("ai.pipestream.microsoft.v1.GroupChange");
    }

    /** Read, Edit, Limited Access, view-without-open and two levels on one assignment; users, a claim and a directory group. */
    private static final String ACL = """
            securable { list_item { site_id: "host,coll,web" list_id: "L" item_id: "7" } }
            assignments { member { id: 4 principal_type: SITE_PRINCIPAL_TYPE_SHAREPOINT_GROUP login_name: "Visitors" }
              roles { name: "Read" base_permissions_low: 138612833 } }
            assignments { member { id: 5 principal_type: SITE_PRINCIPAL_TYPE_SHAREPOINT_GROUP login_name: "Members" }
              roles { name: "Limited Access" base_permissions_low: 134287360 }
              roles { name: "Edit" base_permissions_low: 1011030767 } }
            assignments { member { id: 11 principal_type: SITE_PRINCIPAL_TYPE_SHAREPOINT_GROUP login_name: "Limited" }
              roles { name: "Limited Access" base_permissions_low: 134287360 } }
            assignments { member { id: 12 principal_type: SITE_PRINCIPAL_TYPE_SHAREPOINT_GROUP login_name: "Listers" }
              roles { name: "View list items only" base_permissions_low: 1 } }
            assignments { member { id: 20 principal_type: SITE_PRINCIPAL_TYPE_USER
                login_name: "i:0#.f|membership|ada@contoso.com" user_principal_name: "ada@contoso.com" email: "ada@example.com" }
              roles { name: "Read" base_permissions_low: 138612833 } }
            assignments { member { id: 21 principal_type: SITE_PRINCIPAL_TYPE_USER login_name: "i:0#.f|guest" email: "guest@example.org" }
              roles { name: "Read" base_permissions_low: 138612833 } }
            assignments { member { id: 22 principal_type: SITE_PRINCIPAL_TYPE_USER login_name: "app@sharepoint" }
              roles { name: "Full Control" base_permissions_low: 4294967295 } }
            assignments { member { id: 30 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP
                login_name: "c:0o.c|federateddirectoryclaimprovider|g-1" directory_object_id: "g-1" }
              roles { name: "Read" base_permissions_low: 138612833 } }
            assignments { member { id: 31 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP
                login_name: "c:0-.f|rolemanager|spo-grid-all-users/t" }
              roles { name: "Read" base_permissions_low: 138612833 } }
            assignments { member { id: 32 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP
                login_name: "c:0o.c|federateddirectoryclaimprovider|g-2_o" directory_object_id: "g-2"
                directory_group_owners: true }
              roles { name: "Edit" base_permissions_low: 1011030767 } }
            assignments { member { id: 33 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP }
              roles { name: "Read" base_permissions_low: 138612833 } }
            completeness: ACL_COMPLETENESS_COMPLETE
            """;

    @Test
    void assignmentsThatViewItemsBecomeReadRulesAndLimitedAccessGrantsNothing() throws Exception {
        DocumentSecurity security = map(parseText(siteAcl, ACL));

        assertThat(security.getPermissionsList()).extracting(r -> r.getIdentityType() + ":" + r.getIdentity())
                .containsExactly("sharepoint-group:host,coll,web/4", "sharepoint-group:host,coll,web/5",
                        "user-principal-name:ada@contoso.com", "email:guest@example.org", "entra-group:g-1",
                        "sharepoint-claim:c:0-.f|rolemanager|spo-grid-all-users/t", "entra-group-owner:g-2",
                        "sharepoint-site-admin:host,coll,web");
        assertThat(security.getPermissionsList()).allSatisfy(r ->
                assertThat(r.getAccess()).isEqualTo(Access.ACCESS_READ));
        assertThat(security.getRequiredRuleSetsList()).isEmpty();
        assertThat(reads(security, "sharepoint-group:host,coll,web/11")).as("Limited Access only").isFalse();
        assertThat(reads(security, "sharepoint-group:host,coll,web/12")).as("lists items, cannot open them").isFalse();
        assertThat(reads(security, "public:public")).as("the Everyone-except-external claim grants no one").isFalse();
        assertThat(security.getPermissionsList()).as("a claim with neither object id nor login name maps to no rule")
                .noneSatisfy(r -> assertThat(r.getIdentity()).isBlank());
        assertThat(reads(security, "user-principal-name:ADA@contoso.com")).isTrue();
        assertThat(reads(security, "entra-group:g-1")).isTrue();
        assertThat(reads(security, "entra-group-owner:g-2")).isTrue();
        assertThat(reads(security, "entra-group:g-2")).as("members of a group whose owners are granted").isFalse();
        assertThat(reads(security, "sharepoint-site-admin:host,coll,web")).isTrue();
        assertThat(reads(security, "sharepoint-site-admin:other,coll,web")).isFalse();
        assertThat(DocumentSecurityTerms.of(security, List.of()).allow())
                .as("no term carries a blank identity")
                .noneMatch(term -> term.endsWith(":"));
    }

    @Test
    void userIdentityGuardRequiresANonblankUserPrincipalNameOrEmail() throws Exception {
        DocumentSecurity security = map(parseText(siteAcl, """
                securable { list_item { site_id: "host,coll,web" list_id: "L" item_id: "10" } }
                assignments { member { id: 40 principal_type: SITE_PRINCIPAL_TYPE_USER
                    user_principal_name: " \t" email: "falls-back@example.org" }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 41 principal_type: SITE_PRINCIPAL_TYPE_USER
                    user_principal_name: "\u2003" }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 42 principal_type: SITE_PRINCIPAL_TYPE_USER
                    email: "  " }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 43 principal_type: SITE_PRINCIPAL_TYPE_USER
                    user_principal_name: "\034" email: " \u2003" }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 44 principal_type: SITE_PRINCIPAL_TYPE_USER
                    user_principal_name: "kept@contoso.com" email: " " }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                completeness: ACL_COMPLETENESS_COMPLETE
                """));

        var expected = List.of("email:falls-back@example.org", "user-principal-name:kept@contoso.com",
                "sharepoint-site-admin:host,coll,web");
        assertThat(security.getPermissionsList()).extracting(r -> r.getIdentityType() + ":" + r.getIdentity())
                .containsExactlyElementsOf(expected);
        assertThat(DocumentSecurityTerms.of(security, List.of()).allow()).containsExactlyElementsOf(expected);
        assertThat(reads(security, "email:falls-back@example.org")).isTrue();
        assertThat(reads(security, "user-principal-name:kept@contoso.com")).isTrue();
    }

    @Test
    void preferredIdentityUsesDocumentAclWhitespaceSemantics() throws Exception {
        var whitespace = IntStream.rangeClosed(0, Character.MAX_CODE_POINT).filter(Character::isWhitespace);
        var boundaries = IntStream.of(0, 0x1b, 0x21, 0x85, 0xa0, 0x2007, 0x200b, 0x202f, 0x1f600);
        for (int codePoint : IntStream.concat(whitespace, boundaries).toArray()) {
            String preferred = Character.toString(codePoint);
            DocumentSecurity security = map(parseText(siteAcl, """
                    securable { site_id: "site" }
                    assignments { member { id: 1 principal_type: SITE_PRINCIPAL_TYPE_USER
                        user_principal_name: "%s" email: "fallback@example.org" }
                      roles { base_permissions_low: 33 } }
                    completeness: ACL_COMPLETENESS_COMPLETE
                    """.formatted(TextFormat.escapeBytes(ByteString.copyFromUtf8(preferred)))));
            String expected = preferred.isBlank() ? "email:fallback@example.org" : "user-principal-name:" + preferred;
            assertThat(security.getPermissionsList()).as("U+%04X", codePoint)
                    .extracting(rule -> rule.getIdentityType() + ":" + rule.getIdentity())
                    .containsExactly(expected, "sharepoint-site-admin:site");
        }
    }

    @Test
    void securityGroupIdentityGuardRequiresDirectoryObjectIdOrLoginName() throws Exception {
        DocumentSecurity security = map(parseText(siteAcl, """
                securable { list_item { site_id: "host,coll,web" list_id: "L" item_id: "9" } }
                assignments { member { id: 33 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 34 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP
                    directory_object_id: "g-id-only" }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 35 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP
                    directory_object_id: " \u2003" login_name: "claim-with-login" }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 36 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP
                    login_name: " \\t" }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 37 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP
                    directory_object_id: "\\034" }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 38 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP
                    directory_object_id: "\u00a0" login_name: "other-claim" }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                completeness: ACL_COMPLETENESS_COMPLETE
                """));

        var expected = List.of("entra-group:g-id-only", "sharepoint-claim:claim-with-login",
                "entra-group:\u00a0", "sharepoint-site-admin:host,coll,web");
        assertThat(security.getPermissionsList()).extracting(r -> r.getIdentityType() + ":" + r.getIdentity())
                .containsExactlyElementsOf(expected);
        assertThat(DocumentSecurityTerms.of(security, List.of()).allow()).containsExactlyElementsOf(expected);
        assertThat(reads(security, "entra-group:g-id-only")).isTrue();
        assertThat(reads(security, "sharepoint-claim:claim-with-login")).isTrue();
        assertThat(reads(security, "sharepoint-claim:any")).isFalse();
        assertThat(reads(security, "public:public")).isFalse();
    }

    @Test
    void ofTheGroupsOfSharingLinksOnlyALinkForNamedPeopleGrantsRead() throws Exception {
        String link = """
                assignments { member { id: %d principal_type: SITE_PRINCIPAL_TYPE_SHAREPOINT_GROUP
                    login_name: "SharingLinks.i-1.%s.s-%d"
                    sharing_link { item_unique_id: "i-1" kind: "%s" share_id: "s-%d" scope: "%s" } }
                  roles { name: "%s" base_permissions_low: %d } }
                """;
        DocumentSecurity security = map(parseText(siteAcl, """
                securable { list_item { site_id: "host,coll,web" list_id: "L" item_id: "8" } }
                assignments { member { id: 4 principal_type: SITE_PRINCIPAL_TYPE_SHAREPOINT_GROUP login_name: "Visitors" }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                assignments { member { id: 35 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP
                    directory_object_id: "g-org-link"
                    sharing_link { item_unique_id: "i-1" kind: "OrganizationView" share_id: "s-35" scope: "organization" } }
                  roles { name: "Read" base_permissions_low: 138612833 } }
                """
                + link.formatted(40, "OrganizationView", 40, "OrganizationView", 40, "organization", "Read", 138612833)
                + link.formatted(41, "OrganizationEdit", 41, "OrganizationEdit", 41, "organization", "Contribute",
                        1011028719)
                + link.formatted(42, "AnonymousView", 42, "AnonymousView", 42, "anonymous", "Read", 138612833)
                + link.formatted(43, "Flexible", 43, "Flexible", 43, "users", "Read", 138612833)
                + link.formatted(44, "Flexible", 44, "Flexible", 44, "users", "Limited Access", 134287360)
                + link.formatted(45, "LaterKind", 45, "LaterKind", 45, "", "Read", 138612833)
                + link.formatted(46, "CustomScope", 46, "CustomScope", 46, "external", "Read", 138612833)
                + "completeness: ACL_COMPLETENESS_COMPLETE\n"));

        assertThat(security.getPermissionsList()).extracting(r -> r.getIdentityType() + ":" + r.getIdentity())
                .containsExactly("sharepoint-group:host,coll,web/4", "sharepoint-group:host,coll,web/43",
                        "sharepoint-site-admin:host,coll,web");
        assertThat(reads(security, "sharepoint-group:host,coll,web/43")).as("a link for named people").isTrue();
        assertThat(reads(security, "sharepoint-group:host,coll,web/40")).as("an organization view link").isFalse();
        assertThat(reads(security, "sharepoint-group:host,coll,web/41")).as("an organization edit link").isFalse();
        assertThat(reads(security, "sharepoint-group:host,coll,web/42")).as("a link for anyone").isFalse();
        assertThat(reads(security, "sharepoint-group:host,coll,web/44"))
                .as("a link for named people that holds only Limited Access").isFalse();
        assertThat(reads(security, "sharepoint-group:host,coll,web/45")).as("a link of an unknown kind").isFalse();
        assertThat(reads(security, "sharepoint-group:host,coll,web/46")).as("a link with an unrecognized scope").isFalse();
        assertThat(reads(security, "entra-group:g-org-link"))
                .as("a security group carrying a non-users sharing link").isFalse();
    }

    @Test
    void anIncompleteAclMapsToNoRuleAndDenies() throws Exception {
        for (String completeness : List.of("ACL_COMPLETENESS_UNAVAILABLE", "ACL_COMPLETENESS_UNSPECIFIED")) {
            DocumentSecurity security = map(parseText(siteAcl, ACL.replace("ACL_COMPLETENESS_COMPLETE", completeness)));
            assertThat(security.getPermissionsList()).as(completeness).isEmpty();
            assertThat(reads(security, "sharepoint-group:host,coll,web/4")).isFalse();
        }
    }

    @Test
    void groupMembersLinkToTheSiteGroup() throws Exception {
        String group = """
                site_id: "host,coll,web"
                group { id: 4 title: "Visitors" }
                members { id: 20 principal_type: SITE_PRINCIPAL_TYPE_USER user_principal_name: "ada@contoso.com" }
                members { id: 21 principal_type: SITE_PRINCIPAL_TYPE_USER email: "guest@example.org" }
                members { id: 22 principal_type: SITE_PRINCIPAL_TYPE_USER login_name: "app@sharepoint" }
                members { id: 30 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP directory_object_id: "g-1" }
                members { id: 31 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP login_name: "c:0(.s|true" }
                completeness: ACL_COMPLETENESS_COMPLETE
                """;
        assertThat(mapIdentityLinks(registry, links, Map.of("group", parseText(siteGroupMembers, group)), "sp-links"))
                .extracting(l -> l.getFrom().getIdentityType() + ":" + l.getFrom().getIdentity() + " -> "
                        + l.getTo().getIdentityType() + ":" + l.getTo().getIdentity())
                .containsExactly("user-principal-name:ada@contoso.com -> sharepoint-group:host,coll,web/4",
                        "email:guest@example.org -> sharepoint-group:host,coll,web/4",
                        "entra-group:g-1 -> sharepoint-group:host,coll,web/4");
        assertThat(mapIdentityLinks(registry, links, Map.of("group", parseText(siteGroupMembers,
                group.replace("ACL_COMPLETENESS_COMPLETE", "ACL_COMPLETENESS_UNAVAILABLE"))), "sp-links")).isEmpty();
    }

    @Test
    void ofTheGroupsOfSharingLinksOnlyALinkForNamedPeopleLinksItsMembers() throws Exception {
        String group = """
                site_id: "host,coll,web"
                group { id: 43 title: "SharingLinks.i-1.%s.s-43"
                  sharing_link { item_unique_id: "i-1" kind: "%s" share_id: "s-43" scope: "%s" } }
                members { id: 20 principal_type: SITE_PRINCIPAL_TYPE_USER user_principal_name: "ada@contoso.com" }
                members { id: 30 principal_type: SITE_PRINCIPAL_TYPE_SECURITY_GROUP directory_object_id: "g-1" }
                completeness: ACL_COMPLETENESS_COMPLETE
                """;
        assertThat(mapIdentityLinks(registry, links, Map.of("group", parseText(siteGroupMembers,
                group.formatted("Flexible", "Flexible", "users"))), "sp-links"))
                .extracting(l -> l.getFrom().getIdentityType() + ":" + l.getFrom().getIdentity() + " -> "
                        + l.getTo().getIdentityType() + ":" + l.getTo().getIdentity())
                .containsExactly("user-principal-name:ada@contoso.com -> sharepoint-group:host,coll,web/43",
                        "entra-group:g-1 -> sharepoint-group:host,coll,web/43");
        for (String[] link : List.of(new String[] {"OrganizationView", "organization"},
                new String[] {"OrganizationEdit", "organization"}, new String[] {"AnonymousView", "anonymous"},
                new String[] {"LaterKind", ""})) {
            assertThat(mapIdentityLinks(registry, links, Map.of("group", parseText(siteGroupMembers,
                    group.formatted(link[0], link[0], link[1]))), "sp-links")).as(link[0]).isEmpty();
        }
    }

    @Test
    void groupMembersAndNestedGroupsLinkToTheEntraGroup() throws Exception {
        String change = """
                group { id: "g-parent" }
                member_changes { id: "u-1" type: "user" }
                member_changes { id: "g-child" type: "group" }
                member_changes { id: "u-2" type: "user" removed: true }
                member_changes { id: "d-1" type: "device" }
                """;
        List<IdentityLink> mapped = mapIdentityLinks(
                registry, groupLinks, Map.of("change", parseText(groupChange, change)), "entra-groups");
        assertThat(mapped)
                .extracting(l -> l.getFrom().getIdentityType() + ":" + l.getFrom().getIdentity() + " -> "
                        + l.getTo().getIdentityType() + ":" + l.getTo().getIdentity())
                .containsExactly("entra-user:u-1 -> entra-group:g-parent", "entra-group:g-child -> entra-group:g-parent");
        assertThat(mapIdentityLinks(
                registry, groupLinks, Map.of("change", parseText(groupChange, change + "removed: true")), "entra-groups"))
                .isEmpty();
        CallerIdentityExpansion expansion = new CallerIdentityExpansion(List.of(
                IdentityLink.newBuilder().setFrom(principal("entra-user:u-9")).setTo(principal("entra-group:g-child"))
                        .build(),
                mapped.get(1)));
        assertThat(expansion.expand(caller("entra-user:u-9")).identities()).as("nested membership")
                .contains(principal("entra-group:g-parent"));
    }

    private static DocumentSecurity map(DynamicMessage acl) throws Exception {
        return mapSecurity(registry, edge, Map.of("acl", acl), "sharepoint-acl");
    }
}
