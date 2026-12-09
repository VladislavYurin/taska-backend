package ru.taska.domain.aggregate;

import ru.taska.domain.dto.UserSummary;
import ru.taska.domain.entity.Worklog;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Страница активных записей времени с профилями её авторов и границей допустимой даты. */
public record WorklogPage(
        List<Worklog> items,
        int page,
        int pageSize,
        long totalCount,
        Map<UUID, UserSummary> authorProfiles,
        LocalDate latestWorkDate
) {
    public boolean hasMore() {
        return (long) page * pageSize + items.size() < totalCount;
    }
}
