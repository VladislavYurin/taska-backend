package ru.taska.archive;

import static ru.taska.archive.ArchiveAuthority.require;

import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.RSAEncrypter;
import java.io.*;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import javax.net.ssl.*;

/** Stand-alone trusted-host client. Never mount its credentials in the Web application. */
public final class ArchiveCaseCli implements ArchiveCase.Archive {
  public static void main(String[] args) {
    try {
      require(args.length == 1 && Set.of("plan", "verify", "deliver").contains(args[0]));
      var input = System.in.readNBytes(32769);
      require(input.length < 32769);
      String[] fields = new String(input, StandardCharsets.US_ASCII).strip().split("\\R");
      require(fields.length == ("deliver".equals(args[0]) ? 2 : 1));
      var key =
          ArchiveAuthority.publicKey(Files.readAllBytes(Path.of(env("ARCHIVE_IAM_PUBLIC_DER"))));
      var assertion = ArchiveAuthority.verify(fields[0], key);
      if ("verify".equals(args[0])) checkPipe();
      var cases =
          new ArchiveCase(
              () -> connect("ARCHIVE_AUDIT"), new ArchiveCaseCli(), ArchiveCaseCli::send);
      var permit = cases.execute(args[0], assertion, fields.length == 2 ? fields[1] : null);
      if (permit != null) {
        Path fifo = checkPipe();
        Files.writeString(
            fifo,
            permit.id() + "\n" + permit.secret() + "\n",
            StandardOpenOption.WRITE,
            LinkOption.NOFOLLOW_LINKS);
      }
    } catch (Exception denied) {
      System.err.println(
          "Archive command unavailable or denied. Consult the private audit receipt.");
      System.exit(1);
    }
  }

  private static String env(String name) {
    var value = System.getenv(name);
    require(value != null && !value.isBlank());
    return value;
  }

  private static String secret(String name) throws IOException {
    return Files.readString(Path.of(env(name))).stripTrailing();
  }

  private static Path checkPipe() throws IOException {
    Path fifo = Path.of(env("ARCHIVE_PERMIT_PIPE"));
    require(
        ((int) Files.getAttribute(fifo, "unix:mode", LinkOption.NOFOLLOW_LINKS) & 0177077)
            == 0010000);
    require(Files.getOwner(fifo).getName().equals(System.getProperty("user.name")));
    return fifo;
  }

  private static Connection connect(String prefix) throws SQLException {
    String url = env(prefix + "_JDBC");
    require(url.matches("jdbc:postgresql://[a-zA-Z0-9._-]+(:[0-9]+)?/[a-zA-Z0-9_]+"));
    var settings = new Properties();
    settings.setProperty("user", env(prefix + "_USER"));
    settings.setProperty("sslmode", "verify-full");
    settings.setProperty("sslrootcert", env(prefix + "_CA"));
    settings.setProperty("connectTimeout", "5");
    settings.setProperty("socketTimeout", "10");
    try {
      settings.setProperty("password", secret(prefix + "_PASSWORD_FILE"));
    } catch (IOException failure) {
      throw new SQLException("Archive credentials unavailable");
    }
    return DriverManager.getConnection(url, settings);
  }

  public boolean ready(UUID tenant, UUID document) throws Exception {
    return query(tenant, document, false) != null;
  }

  public byte[] read(UUID tenant, UUID document) throws Exception {
    return Objects.requireNonNull(query(tenant, document, true));
  }

  private byte[] query(UUID tenant, UUID document, boolean content) throws Exception {
    String sql =
        content
            ? "SELECT content, checksum FROM taska.archive_invoice(?,?,1)"
            : "SELECT checksum FROM taska.archive_invoice(?,?,1)";
    try (var db = connect("ARCHIVE_BILLING");
        var p = db.prepareStatement(sql)) {
      p.setObject(1, tenant);
      p.setObject(2, document);
      try (var row = p.executeQuery()) {
        if (!row.next()) return null;
        byte[] digest = row.getBytes("checksum");
        if (!content) return digest;
        byte[] pdf = row.getBytes("content");
        require(
            pdf != null
                && pdf.length <= 2097152
                && MessageDigest.isEqual(digest, MessageDigest.getInstance("SHA-256").digest(pdf)));
        return pdf;
      }
    }
  }

  static String sealed(ArchiveAuthority a, Map<UUID, byte[]> files) throws Exception {
    require(new ArrayList<>(files.keySet()).equals(a.documents()));
    var body =
        ArchiveAudit.JSON.writeValueAsBytes(
            Map.of(
                "caseId",
                a.caseId(),
                "permitId",
                a.permitId(),
                "recipient",
                a.recipient(),
                "channel",
                a.channel(),
                "documents",
                files));
    var packet =
        new JWEObject(
            new JWEHeader.Builder(JWEAlgorithm.RSA_OAEP_256, EncryptionMethod.A256GCM)
                .contentType("application/json")
                .build(),
            new Payload(body));
    packet.encrypt(new RSAEncrypter(a.recipientKey()));
    return packet.serialize();
  }

  private static void send(ArchiveAuthority a, Map<UUID, byte[]> files) throws Exception {
    URI endpoint = URI.create(env("ARCHIVE_DELIVERY_HTTPS"));
    require(
        "https".equals(endpoint.getScheme())
            && endpoint.getUserInfo() == null
            && endpoint.getRawQuery() == null);
    var tls = SSLContext.getInstance("TLS");
    var keys = KeyStore.getInstance("PKCS12");
    var password = secret("ARCHIVE_TLS_PASSWORD_FILE").toCharArray();
    try (var stream = Files.newInputStream(Path.of(env("ARCHIVE_TLS_KEYSTORE")))) {
      keys.load(stream, password);
    }
    var manager = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    manager.init(keys, password);
    Arrays.fill(password, '\0');
    tls.init(manager.getKeyManagers(), null, null);
    try (var client =
        HttpClient.newBuilder()
            .sslContext(tls)
            .connectTimeout(Duration.ofSeconds(5))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build()) {
      var request =
          HttpRequest.newBuilder(endpoint)
              .timeout(Duration.ofSeconds(20))
              .header("Content-Type", "application/jose")
              .header("Idempotency-Key", a.permitId().toString())
              .header("X-Delivery-Channel", a.channel().toString())
              .POST(HttpRequest.BodyPublishers.ofString(sealed(a, files)))
              .build();
      var response = client.send(request, HttpResponse.BodyHandlers.discarding());
      require(
          response.statusCode() == 204
              && response
                  .headers()
                  .firstValue("X-Confirmed-Permit")
                  .filter(a.permitId().toString()::equals)
                  .isPresent());
    }
  }
}
