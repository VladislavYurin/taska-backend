import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.Security;
import java.util.Arrays;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.SecretKey;

/** Invoked as an unprivileged user. Write the HMAC only to a private file. */
public final class FreeKeyCheck {
  public static void main(String[] args) throws Exception {
    var provider = Security.getProvider("SunPKCS11-TaskaFree");
    var store = KeyStore.getInstance("PKCS11", provider);
    var pin = Files.readString(Path.of("/run/identity/hsm.pin")).stripTrailing().toCharArray();
    try {
      store.load(null, pin);
    } finally {
      Arrays.fill(pin, '\0');
    }
    var key = store.getKey("taska-free-eligibility-v1", null);
    if (!(key instanceof SecretKey secret) || secret.getFormat() != null) {
      throw new IllegalStateException("Missing or exportable FREE key");
    }
    var signer = Mac.getInstance("HmacSHA256", provider);
    signer.init(secret);
    var value = signer.doFinal("taska/stage/FREE/key-check/v1".getBytes(StandardCharsets.US_ASCII));
    Files.writeString(Path.of(args[0]), HexFormat.of().formatHex(value) + "\n");
  }
}
