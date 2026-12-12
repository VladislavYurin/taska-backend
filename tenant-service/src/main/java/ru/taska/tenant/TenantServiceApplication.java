package ru.taska.tenant;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@org.springframework.context.annotation.Import(ru.taska.jobs.NativeTenantOutbox.class)
@SpringBootApplication
public class TenantServiceApplication {
  public static void main(String[] args) {
    SpringApplication.run(TenantServiceApplication.class, args);
  }
}
