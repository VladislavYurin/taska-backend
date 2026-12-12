package ru.taska.billing;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.apache.pdfbox.pdmodel.*;
import org.apache.pdfbox.pdmodel.common.PDRectangle;
import org.apache.pdfbox.pdmodel.font.*;
import ru.taska.api.b2b.v1.BillingAddress;
import ru.taska.api.b2b.v1.Invoice;
import ru.taska.api.b2b.v1.Money;
import tools.jackson.databind.json.JsonMapper;

/** Explicit field allowlist. No credentials, payment instrument or current-profile lookup. */
record InvoicePdf(String liveSellerTemplate) implements InvoiceDocuments.Renderer {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final String FONT = "/org/apache/pdfbox/resources/ttf/LiberationSans-Regular.ttf";

  public byte[] render(Invoice i, String terms) throws IOException {
    var t = JSON.readTree(terms);
    String environment = t.path("environment").asString(""),
        template = t.path("documentTemplateVersion").asString(""),
        sellerVersion = t.path("seller").path("profileVersion").asString(""),
        config = t.path("configurationVersion").asString("");
    boolean sandbox = "COMMERCIAL_ENVIRONMENT_SANDBOX".equals(environment);
    if (!template.equals("doc-v1")
        || sellerVersion.isBlank()
        || config.isBlank()
        || (!sandbox
            && (!"COMMERCIAL_ENVIRONMENT_LIVE".equals(environment)
                || !liveSellerTemplate.equals(sellerVersion + "/" + template))))
      throw new IOException("Unapproved invoice format");
    var s = i.getSeller();
    var b = i.getBuyer();
    List<String> rows = new ArrayList<>();
    rows.add((sandbox ? "SANDBOX   /   " : "") + "INVOICE    " + i.getNumber());
    rows.add("Issued   " + i.getIssuedAt() + "      Due   " + i.getDueAt());
    if (i.hasPeriodStartsAt())
      rows.add("Period   " + i.getPeriodStartsAt() + " - " + i.getPeriodEndsAt());
    rows.add("");
    rows.add("SELLER     " + s.getLegalName());
    rows.add("Registration    " + s.getRegistrationId() + "     Tax ID    " + s.getTaxId());
    rows.add(address(s.getAddress()));
    rows.add("");
    rows.add("BUYER      " + b.getName());
    if (b.hasTaxId()) rows.add("Tax ID    " + b.getTaxId());
    rows.add(address(b.getAddress()));
    rows.add("");
    rows.add("SERVICES");
    for (var line : i.getLinesList()) {
      rows.add(
          line.getQuantity()
              + " x "
              + line.getDescription()
              + "     Net   "
              + price(line.getNet()));
      for (var tax : line.getTaxesList())
        rows.add(
            "   "
                + tax.getLabel()
                + "    "
                + new BigDecimal(tax.getRate())
                    .movePointRight(2)
                    .stripTrailingZeros()
                    .toPlainString()
                + "%    "
                + price(tax.getAmount()));
      rows.add("   Line total    " + price(line.getTotal()));
    }
    rows.add("");
    rows.add("TOTAL INCLUDING TAX      " + price(i.getTotal()));
    if (i.hasFxQuote())
      rows.add("EUR/USD    " + i.getFxQuote().getRate() + "    " + i.getFxQuote().getObservedAt());
    rows.add("Payment method     " + i.getPaymentMethod().name().substring(15));
    if (i.hasWireInstructions()) rows.add("Reference    " + i.getWireInstructions().getReference());
    rows.add("");
    rows.add(
        "Seller " + sellerVersion + "      Configuration " + config + "      Template " + template);
    try (var document = new PDDocument();
        var fontStream = InvoicePdf.class.getResourceAsStream(FONT)) {
      var font = PDType0Font.load(document, fontStream);
      List<String> wrapped = new ArrayList<>();
      for (String row : rows) wrap(font, row, wrapped);
      for (int from = 0; from < wrapped.size(); from += 36) {
        var page = new PDPage(PDRectangle.A4);
        document.addPage(page);
        try (var content = new PDPageContentStream(document, page)) {
          content.setNonStrokingColor(0.10f, 0.22f, 0.35f);
          content.beginText();
          content.newLineAtOffset(45, 778);
          content.setLeading(19);
          for (int row = from; row < Math.min(from + 36, wrapped.size()); row++) {
            content.setFont(font, row == 0 ? 15 : 10);
            content.showText(wrapped.get(row));
            content.newLine();
          }
          content.endText();
        }
      }
      var output = new ByteArrayOutputStream();
      document.save(output);
      return output.toByteArray();
    }
  }

  private static void wrap(PDFont font, String text, List<String> lines) throws IOException {
    if (text.codePoints()
        .anyMatch(c -> Character.isISOControl(c) || Character.getType(c) == Character.FORMAT))
      throw new IOException("Invalid invoice field");
    StringBuilder line = new StringBuilder();
    float width = 0, limit = lines.isEmpty() ? 33000 : 50000;
    for (int pos = 0; pos < text.length(); ) {
      int c = text.codePointAt(pos);
      pos += Character.charCount(c);
      float w = font.getStringWidth(Character.toString(c));
      if (width + w > limit) {
        lines.add(line.toString());
        line.setLength(0);
        width = 0;
      }
      line.appendCodePoint(c);
      width += w;
    }
    lines.add(line.toString());
  }

  private static String price(Money m) {
    return new BigDecimal(m.getAmountMinor())
            .movePointLeft(Math.toIntExact(m.getExponent()))
            .toPlainString()
        + " "
        + m.getCurrency().name().substring(9);
  }

  private static String address(BillingAddress a) {
    return a.getLine1()
        + " "
        + a.getLine2()
        + ", "
        + a.getPostalCode()
        + " "
        + a.getCity()
        + " "
        + a.getCountry();
  }
}
