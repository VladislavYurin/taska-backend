package ru.taska.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.AdminGrant;

class AdminGrantCompatibilityTest {
  @Test
  void oldConsumerIgnoresAndPreservesNewOptionalMetadataIncludingExplicitFalse() throws Exception {
    var current = AdminGrant.getDescriptor().getFile();
    var legacy = current.toProto().toBuilder().clearMessageType();
    for (var message : current.toProto().getMessageTypeList()) {
      if (message.getName().equals("AdminGrant")) {
        var old = message.toBuilder().clearField().clearOneofDecl();
        for (var field : message.getFieldList()) if (field.getNumber() <= 10) old.addField(field);
        legacy.addMessageType(old);
      } else legacy.addMessageType(message);
    }
    var file = Descriptors.FileDescriptor.buildFrom(legacy.build(),
        current.getDependencies().toArray(Descriptors.FileDescriptor[]::new));
    var oldType = file.findMessageTypeByName("AdminGrant");
    for (boolean active : new boolean[] {false, true}) {
      var value = AdminGrant.newBuilder().setId("owned").setVersion("1")
          .setOauthClientId("owned-client").setActive(active).build();
      var old = DynamicMessage.parseFrom(oldType, value.toByteArray());
      assertEquals("owned", old.getField(oldType.findFieldByName("id")));
      assertTrue(old.getUnknownFields().asMap().containsKey(11));
      assertTrue(old.getUnknownFields().asMap().containsKey(12));
      assertEquals(value, AdminGrant.parseFrom(old.toByteArray()));
    }
    assertFalse(AdminGrant.parseFrom(DynamicMessage.newBuilder(oldType).build().toByteArray()).hasActive());
  }
}
