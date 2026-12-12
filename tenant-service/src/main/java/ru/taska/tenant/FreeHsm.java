package ru.taska.tenant;

import java.nio.file.*;
import java.security.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Semaphore;
import javax.crypto.Mac;
import javax.crypto.SecretKey;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.tenant.FreeEligibilityDependencies.HmacAuthority;
import ru.taska.tenant.FreeEligibilityDependencies.KeySet;

/** The operator installs a dedicated PKCS#11 slot. Key bytes never enter the application. */
final class FreeHsm implements HmacAuthority {
  private final int active;
  private final String matching, pinFile;
  private final Semaphore inFlight = new Semaphore(4);

  FreeHsm(int active, String matching, String pinFile) {
    this.active = active;
    this.matching = matching;
    this.pinFile = pinFile;
  }

  private KeySet versions() {
    var versions = new HashSet<Integer>();
    for (String text : matching.split(",", -1)) {
      if (!text.matches("[1-9][0-9]{0,8}")
          || !versions.add(Integer.parseInt(text))
          || versions.size() > 32) throw NativeFreeProviders.policy();
    }
    if (!versions.contains(active)) throw NativeFreeProviders.policy();
    return new KeySet(active, versions);
  }

  @Override
  public Mono<KeySet> keys() {
    return Mono.fromCallable(this::versions);
  }

  @Override
  public Mono<byte[]> sign(int version, byte[] message) {
    return Mono.fromCallable(
            () -> {
              if (!versions().matchingVersions().contains(version) || !inFlight.tryAcquire())
                throw NativeFreeProviders.policy();
              try {
                return signOnToken(version, message);
              } finally {
                inFlight.release();
              }
            })
        .subscribeOn(Schedulers.boundedElastic())
        .timeout(Duration.ofSeconds(5))
        .onErrorMap(e -> NativeFreeProviders.policy());
  }

  private byte[] signOnToken(int version, byte[] data) throws Exception {
    Provider provider = Security.getProvider("SunPKCS11-TaskaFree");
    if (provider == null) throw NativeFreeProviders.policy();
    var path = Path.of(pinFile);
    if (!path.isAbsolute() || !Files.isRegularFile(path) || Files.size(path) > 256)
      throw NativeFreeProviders.policy();
    var store = KeyStore.getInstance("PKCS11", provider);
    byte[] bytes = Files.readAllBytes(path);
    char[] pin = null;
    try {
      int n = bytes.length;
      if (n > 0 && bytes[n - 1] == 10) n--;
      if (n == 0 || n > 255) throw NativeFreeProviders.policy();
      pin = new char[n];
      for (int i = 0; i < n; i++) {
        if (bytes[i] < 32 || bytes[i] > 126) throw NativeFreeProviders.policy();
        pin[i] = (char) bytes[i];
      }
      store.load(null, pin);
    } finally {
      Arrays.fill(bytes, (byte) 0);
      if (pin != null) Arrays.fill(pin, (char) 0);
    }
    Key key = store.getKey("taska-free-eligibility-v" + version, null);
    if (!(key instanceof SecretKey secret) || secret.getFormat() != null)
      throw NativeFreeProviders.policy();
    Mac signer = Mac.getInstance("HmacSHA256", provider);
    signer.init(secret);
    return signer.doFinal(data);
  }
}
