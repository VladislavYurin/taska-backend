package ru.taska.service.readonly;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.domain.DbColumnType;

class RetentionReadTest {
  @Test
  void deletedProfileHiddenFromClassicAndTrustedQueriesBeforeCountAndPage() {
    var query = new ReadOnlyQueryBuilder(mock(ReadOnlyQueryValidator.class));
    var fields = Map.of("id", DbColumnType.UUID);
    var scope = new AdminReadScope(true, null, UUID.randomUUID());
    String id = UUID.randomUUID().toString();
    var classic =
        query.buildSafePageableListQueries(
            "auth", "taska", "users", 0, 10, null, "asc", Map.of(), fields, "id");
    var trusted =
        query.buildSafePageableListQueries(
            "auth", "taska", "users", 0, 10, null, "asc", Map.of(), fields, "id", scope);
    for (var q :
        java.util.List.of(
            classic.selectQuery(),
            classic.countQuery(),
            trusted.selectQuery(),
            trusted.countQuery(),
            query.buildSafeGetByIdQuery("auth", "taska", "users", "id", id),
            query.buildSafeGetByIdQuery("auth", "taska", "users", "id", id, fields, scope)))
      assertThat(q.parameterizedQuery()).contains("account_deleted_at IS NULL");
  }
}
