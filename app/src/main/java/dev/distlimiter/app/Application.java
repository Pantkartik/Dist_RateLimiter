package dev.distlimiter.app;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * The deployable service: two cheap endpoints behind the rate-limit filter, configured entirely by environment
 * variables (DISTLIMITER_LIMIT, DISTLIMITER_STORE_HOST, ...; see docs/SERVICE.md and docs/DEPLOY.md).
 */
@SpringBootApplication
public class Application {

    @RestController
    static class Endpoints {
        @GetMapping("/hello")
        String hello() {
            return "hello\n";
        }

        @GetMapping("/health")
        String health() {
            return "ok\n";
        }
    }

    public static void main(String[] args) {
        SpringApplication.run(Application.class, args);
    }
}
