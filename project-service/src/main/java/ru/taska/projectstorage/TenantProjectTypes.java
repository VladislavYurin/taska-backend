package ru.taska.projectstorage;

import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import reactor.core.publisher.Mono;
import ru.taska.api.project.v1.ChangeProjectIssueTypeRequest;
import ru.taska.api.project.v1.ListProjectIssueTypesResponse;
import ru.taska.api.project.v1.ProjectIssueTypeResponse;
import ru.taska.api.project.v1.ReorderProjectIssueTypesRequest;
import ru.taska.domain.ProjectIssueType;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.mapper.ProjectMapper;
import ru.taska.service.ProjectIssueTypeService;

/** Изменение реестра только после проверки текущих прав, в транзакции выбранной компании. */
public final class TenantProjectTypes {
  private final TenantProjectApi api;
  private final TenantProjectStore store;
  private final ProjectMapper mapper;

  public TenantProjectTypes(TenantProjectApi api, TenantProjectStore store, ProjectMapper mapper) {
    this.api = api;
    this.store = store;
    this.mapper = mapper;
  }

  public Mono<ProjectIssueTypeResponse> update(ChangeProjectIssueTypeRequest q) {
    return Mono.defer(
        () -> {
          ProjectIssueTypeService.validateCode(q.getCode());
          if (q.getClearIcon() && q.hasIcon()) throw invalid("icon и clear_icon несовместимы");
          if (!q.hasName()
              && !q.hasColor()
              && !q.hasIcon()
              && !q.getClearIcon()
              && !q.hasShape()
              && !q.hasSortOrder()) throw invalid("Требуется хотя бы одно поле");
          UUID project = TenantProjectApi.uuid(q.getProjectId());
          return api.typeFrame(q.getActorUserId())
              .flatMap(
                  f ->
                      store.execute(
                          s ->
                              api.typeWrite(s, f, project, null)
                                  .then(s.operations().requireFree(project))
                                  .then(s.types().find(project, q.getCode()))
                                  .switchIfEmpty(
                                      Mono.error(
                                          new DomainException(
                                              DomainStatus.NOT_FOUND, "Тип не найден в проекте")))
                                  .map(
                                      old ->
                                          ProjectIssueTypeService.validate(
                                              new ProjectIssueType(
                                                  project,
                                                  old.code(),
                                                  q.hasName() ? q.getName() : old.name(),
                                                  q.hasColor() ? q.getColor() : old.color(),
                                                  q.getClearIcon()
                                                      ? null
                                                      : q.hasIcon() ? q.getIcon() : old.icon(),
                                                  q.hasShape() ? q.getShape() : old.shape(),
                                                  q.hasSortOrder()
                                                      ? q.getSortOrder()
                                                      : old.sortOrder(),
                                                  old.createdAt(),
                                                  old.updatedAt(),
                                                  old.generation())))
                                  .flatMap(s.types()::update)
                                  .flatMap(
                                      saved ->
                                          s.types()
                                              .syncLegacySettings(
                                                  project, UUID.fromString(f.context().actorId()))
                                              .thenReturn(mapper.toIssueTypeResponse(saved)))));
        });
  }

  public Mono<ListProjectIssueTypesResponse> reorder(ReorderProjectIssueTypesRequest q) {
    return Mono.defer(
        () -> {
          var codes = q.getCodesList();
          if (codes.isEmpty() || Set.copyOf(codes).size() != codes.size())
            throw invalid("codes должен быть полной перестановкой без повторов");
          codes.forEach(ProjectIssueTypeService::validateCode);
          UUID project = TenantProjectApi.uuid(q.getProjectId());
          return api.typeFrame(q.getActorUserId())
              .flatMap(
                  f ->
                      store.execute(
                          s ->
                              api.typeWrite(s, f, project, null)
                                  .then(s.operations().requireFree(project))
                                  .then(s.types().list(project).collectList())
                                  .flatMap(
                                      current -> {
                                        if (!current.stream()
                                            .map(ProjectIssueType::code)
                                            .collect(Collectors.toSet())
                                            .equals(Set.copyOf(codes)))
                                          return Mono.error(
                                              new DomainException(
                                                  DomainStatus.ABORTED,
                                                  "Реестр изменился; перечитайте типы",
                                                  Map.of("reason", "ISSUE_TYPES_CHANGED")));
                                        return s.types()
                                            .reorder(project, codes)
                                            .then(
                                                s.types()
                                                    .syncLegacySettings(
                                                        project,
                                                        UUID.fromString(f.context().actorId())))
                                            .then(
                                                s.types()
                                                    .list(project)
                                                    .map(mapper::toIssueTypeResponse)
                                                    .collectList())
                                            .map(
                                                items ->
                                                    ListProjectIssueTypesResponse.newBuilder()
                                                        .addAllItems(items)
                                                        .build());
                                      })));
        });
  }

  private static DomainException invalid(String message) {
    return new DomainException(DomainStatus.INVALID_ARGUMENT, message);
  }
}
