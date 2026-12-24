package ru.taska.billing.fixtures;

import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** Управление моделью PSP только внутри явно собранной локальной fixture, отсутствует в production JAR. */
@RestController
@ConditionalOnProperty(name = "taska.owned-fixture.autopay", havingValue = "true")
public class OwnedAutopayControl {
  private final OwnedAutopayProvider provider;
  public OwnedAutopayControl(OwnedAutopayProvider provider) { this.provider = provider; }
  @PostMapping("/owned-provider/setups/{id}/approve")
  public Map<String,Object> approve(@PathVariable UUID id) {
    provider.approve(id); return Map.of("approved", true);
  }
  @PostMapping("/owned-provider/control")
  public Map<String,Object> control(@RequestBody Map<String,Boolean> body) {
    if (body.containsKey("offline")) provider.offline = body.get("offline");
    if (body.containsKey("loseBeginResponse")) provider.loseBeginResponse = body.get("loseBeginResponse");
    if (body.containsKey("revoked")) provider.revoked = body.get("revoked");
    return Map.of("begins",provider.begins.get());
  }
}
