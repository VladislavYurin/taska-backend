package ru.taska.archive;

import java.sql.*;
import java.time.*;
import java.util.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

final class ArchiveAudit {
  static final JsonMapper JSON = JsonMapper.builder().build();
  private final Connection db;
  private final ArchiveAuthority a;

  ArchiveAudit(Connection db, ArchiveAuthority a) throws SQLException {
    this.db = db;
    this.a = a;
    db.setAutoCommit(false);
    // All decisions, including replacement permits, are serialized by case.
    try (var p = db.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?::text,0))")) {
      p.setObject(1, a.caseId());
      p.execute();
    }
  }

  Instant now() throws SQLException {
    try (var p = db.prepareStatement("SELECT clock_timestamp()");
        var r = p.executeQuery()) {
      r.next();
      return r.getTimestamp(1).toInstant();
    }
  }

  JsonNode receipt(String action, UUID permit) throws SQLException {
    try (var p =
        db.prepareStatement(
            """
            SELECT details_json::text FROM taska.admin_audit_log
            WHERE case_id=? AND action=? AND (?::uuid IS NULL OR permit_id=?)
            ORDER BY created_at DESC LIMIT 1
            """)) {
      p.setObject(1, a.caseId());
      p.setString(2, action);
      p.setObject(3, permit);
      p.setObject(4, permit);
      try (var r = p.executeQuery()) {
        return r.next() ? JSON.readTree(r.getString(1)) : null;
      }
    }
  }

  boolean matchesCase() throws SQLException {
    try (var p =
        db.prepareStatement(
            """
            SELECT 1 FROM taska.admin_audit_log WHERE case_id=? AND action='CASE_OPENED'
              AND actor_user_id=? AND tenant_id=? AND details_json->'documentIds'=?::jsonb
            """)) {
      p.setObject(1, a.caseId());
      p.setObject(2, a.operatorId());
      p.setObject(3, a.tenantId());
      p.setString(4, JSON.writeValueAsString(a.documents()));
      try (var r = p.executeQuery()) {
        return r.next();
      }
    }
  }

  void append(String action, UUID permit, Map<String, Object> details) throws SQLException {
    try (var p =
        db.prepareStatement(
            """
            INSERT INTO taska.admin_audit_log
              (actor_user_id,actor_display_name,actor_roles,actor_auth_version,channel,tenant_id,request_id,
               action,target_service,target_table,target_id,reason,case_id,permit_id,case_event_key,details_json,created_at)
            VALUES (?,'Archive operator',?::jsonb,?,'OPERATOR_CLI',?,?,
                  ?,'billing','invoice_documents',?,'FINANCIAL_DOCUMENT_REQUEST',?,?,?,?::jsonb,clock_timestamp())
            """)) {
      String role = "GLOBAL_ADMIN".equals(a.role()) ? "GLOBAL_ADMIN" : "SERVICE";
      p.setObject(1, a.operatorId());
      p.setString(2, JSON.writeValueAsString(List.of(role)));
      p.setLong(3, Math.max(a.authVersion(), 0));
      p.setObject(4, a.tenantId());
      p.setString(5, a.requestId().toString());
      p.setString(6, action);
      p.setString(7, a.caseId().toString());
      p.setObject(8, a.caseId());
      p.setObject(9, permit);
      String event =
          switch (action) {
            case "CASE_OPENED", "CASE_CLOSED", "DELIVERY_CONFIRMED" -> action;
            case "ACCESS_DECLINED" -> action + "/" + UUID.randomUUID();
            default -> action + "/" + a.requestId();
          };
      p.setString(10, event);
      p.setString(11, JSON.writeValueAsString(details));
      p.executeUpdate();
    }
  }

  void deny() throws SQLException {
    append(
        "ACCESS_DECLINED",
        null,
        Map.of(
            "caseId",
            a.caseId(),
            "reasonCode",
            "ACCESS_DENIED",
            "policyVersion",
            "ES_V1",
            "verificationOutcome",
            "DENIED"));
    db.commit();
    throw new SecurityException("Archive access denied");
  }

  void commit() throws SQLException {
    db.commit();
  }
}
