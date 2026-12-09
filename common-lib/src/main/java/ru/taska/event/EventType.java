package ru.taska.event;

import java.util.Arrays;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

/** Типы событий, публикуемых через transactional outbox в Kafka. */
@Getter
@RequiredArgsConstructor
public enum EventType {
    ISSUE_CREATED("IssueCreated"),
    ISSUE_ASSIGNED("IssueAssigned"),
    ISSUE_TRANSITIONED("IssueTransitioned"),
    ISSUE_UPDATED("IssueUpdated"),
    ISSUE_DELETED("IssueDeleted"),
    ISSUE_LINK_CREATED("IssueLinkCreated"),
    ISSUE_LINK_DELETED("IssueLinkDeleted"),
    ISSUE_ATTACHMENT_ADDED ("AttachmentAdded"),
    ISSUE_ATTACHMENT_DELETED("AttachmentDeleted"),
    USER_INVITED("UserInvited"),
    USER_SIGNUP_EXISTING_ACCOUNT("UserSignupExistingAccount"),
    PROJECT_CREATED("ProjectCreated"),
    PROJECT_ARCHIVED("ProjectArchived"),
    PROJECT_RESTORED("ProjectRestored"),
  PROJECT_DELETION_ACCEPTED("ProjectDeletionAccepted"),
  PROJECT_DELETED("ProjectDeleted"),
    MEMBER_ADDED("MemberAdded"),
    MEMBER_REMOVED("MemberRemoved"),
    MEMBER_UPDATED("MemberUpdated"),
    USER_ACTIVATED("UserActivated"),
    USER_EMAIL_CHANGED("UserEmailChanged"),
  USER_PASSWORD_CHANGED("UserPasswordChanged"),
    UNSUPPORTED("Unsupported"),
    ISSUE_COMMENT_CREATED("CommentCreated"),
    ISSUE_COMMENT_UPDATED("CommentUpdated"),
    ISSUE_COMMENT_DELETED("CommentDeleted"),
    ISSUE_WATCHED("IssueWatched"),
    ISSUE_UNWATCHED("IssueUnwatched"),
    ISSUE_LABEL_ADDED("LabelAdded"),
    ISSUE_LABEL_REMOVED("LabelRemoved"),
    WORKLOG_ADDED("WorklogAdded"),
    WORKLOG_UPDATED("WorklogUpdated"),
    WORKLOG_DELETED("WorklogDeleted"),
    USER_BLOCKED("UserBlocked"),
    USER_UNBLOCKED("UserUnblocked"),
    PROJECT_UPDATED("ProjectUpdated"),
    PERSONAL_ACCESS_TOKEN_CREATED("PersonalAccessTokenCreated"),
    PERSONAL_ACCESS_TOKEN_REVOKED("PersonalAccessTokenRevoked");

    private final String value;

    public static EventType fromValue(String value) {
        if (value == null) {
            return UNSUPPORTED;
        }

        var normalized = value.trim();

        return Arrays.stream(EventType.values())
                .filter(type -> type.getValue().equalsIgnoreCase(normalized))
                .findFirst()
                .orElse(UNSUPPORTED);
    }
}
