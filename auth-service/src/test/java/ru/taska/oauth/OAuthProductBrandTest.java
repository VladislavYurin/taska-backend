package ru.taska.oauth;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import ru.taska.brand.ProductBrand;
import ru.taska.exception.DomainStatus;

class OAuthProductBrandTest {
  @Test
  void signupMessageUsesConfiguredBrandWithoutChangingTheReasonOrStatus() {
    var failure = OAuthErrors.failure("SIGNUP_REQUIRED", new ProductBrand("A&B 10%"));
    assertThat(failure.getMessage())
        .isEqualTo("Create a A&B 10% account before connecting this application");
    assertThat(failure.getStatus()).isEqualTo(DomainStatus.PERMISSION_DENIED);
    assertThat(failure.getDetails()).containsEntry("reason", "SIGNUP_REQUIRED");
    assertThat(OAuthErrors.failure("SIGNUP_REQUIRED").getMessage()).contains("Ladzu");
    assertThat(OAuthErrors.reason(failure)).isEqualTo("SIGNUP_REQUIRED");
  }
}
