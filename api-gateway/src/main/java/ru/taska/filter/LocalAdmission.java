package ru.taska.filter;

import java.time.Clock;
import java.util.HashMap;
import java.util.Map;

/** Atomically reserve the parent and child. No eviction of live budgets at capacity. */
final class LocalAdmission {
  private static final class Bucket {
    int active, used;
    long until;

    boolean expired(long now) {
      return active == 0 && until <= now;
    }

    void check(GatewayAdmission.Limits limits, long now) {
      if (until > now && used >= limits.requests())
        throw new AdmissionRejected((int) ((until - now + 999) / 1000));
      if (active >= limits.concurrency()) throw new AdmissionRejected(1);
    }

    void take(long now, long window) {
      if (until <= now) {
        until = now + window;
        used = 0;
      }
      used++;
      active++;
    }
  }

  private final Map<String, Map<String, Bucket>> scopes = new HashMap<>();
  private final Clock clock;
  private final long window;
  private final int capacity;
  private long nextSweep;

  LocalAdmission(Clock clock, int seconds, int capacity) {
    this.clock = clock;
    this.window = seconds * 1000L;
    this.capacity = capacity;
  }

  synchronized Runnable reserve(GatewayAdmission.Key key) {
    long now = clock.millis();
    if (now >= nextSweep) {
      scopes.values().forEach(buckets -> buckets.values().removeIf(b -> b.expired(now)));
      nextSweep = now + 1000;
    }
    var parents = scopes.computeIfAbsent(key.scope(), ignored -> new HashMap<>());
    var children = scopes.computeIfAbsent(key.scope() + ".actor", ignored -> new HashMap<>());
    var parent = bucket(parents, key.owner());
    parent.check(key.total(), now);
    var child = bucket(children, key.actor());
    child.check(key.individual(), now);
    parents.put(key.owner(), parent);
    children.put(key.actor(), child);
    parent.take(now, window);
    child.take(now, window);
    return () -> release(parent, child);
  }

  private Bucket bucket(Map<String, Bucket> buckets, String key) {
    var existing = buckets.get(key);
    if (existing != null) return existing;
    if (buckets.size() >= capacity) throw new AdmissionRejected(1);
    return new Bucket();
  }

  private synchronized void release(Bucket parent, Bucket child) {
    parent.active--;
    child.active--;
  }
}
